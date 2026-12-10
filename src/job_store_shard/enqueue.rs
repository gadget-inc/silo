//! Job enqueue operations.

use slatedb::config::WriteOptions;
use slatedb::{IsolationLevel, WriteBatch};
use tracing::{debug, info_span};
use uuid::Uuid;

use crate::codec::{encode_job_info, encode_job_status};
use crate::concurrency::{ConcurrencyManager, RequestTicketOutcome};
use crate::drain_rows::{DrainRow, DrainRowWrites};
use crate::dst_events::{self, DstEvent};
use crate::job::{JobInfo, JobStatus, JobStatusKind, JobView, Limit, ListingSegment};
use crate::job_store_shard::JobStoreShard;
use crate::job_store_shard::JobStoreShardError;
use crate::job_store_shard::counters::{
    BackgroundActionMetricTransition, background_action_queue_counter_transition_is_relevant,
    encode_counter,
};
use crate::job_store_shard::helpers::{
    DbWriteBatcher, TxnWriter, WriteBatcher, decode_job_status_owned, now_epoch_ms, put_task,
    retry_on_txn_conflict,
};
use crate::keys::{
    MetadataIndexValue, StatusEnqueueTimeIndexValue, drain_info_key, drain_status_key,
    idx_enqueue_time_key, idx_metadata_key, idx_moved_start_key, idx_status_enqueue_time_key,
    idx_status_time_key, job_info_key, job_status_key, moved_start_candidate, moved_start_listed,
    status_index_timestamp, tenant_status_counter_key,
};
use crate::metrics::FloatingWaiterProbeResult;
use crate::request_floor::RequestRowWrite;
use crate::retry::RetryPolicy;
use crate::task::{GubernatorRateLimitData, Task};

/// Floating queues for which one write batch has already scheduled a
/// refresh, with the task group each refresh index row was written under.
/// Batch reads see the durable state row, not the batch's pending puts, so
/// without this record every chain walked into the same batch would judge
/// the same stale flag and write its own replacement refresh. Once the
/// batch is durable, its owner marks the recorded groups pending for the
/// refresh drain.
///
/// Also carries the queues on which a chain walked into the batch left a
/// free slot to jobs already waiting (see
/// `ConcurrencyManager::arrival_yields_to_waiters`). Once the batch is
/// durable, its owner nudges the grant scanner for each with
/// `JobStoreShard::request_grants_for_yielded_queues`, so the slot is filled
/// from the queue the arrival just joined.
///
/// It also holds the tracker of every concurrency request row written into
/// the batch. The batch's owner keeps this record alive across the commit
/// and confirms the trackers once the commit has succeeded
/// ([`Self::confirm_request_writes`]). A record dropped without that tells
/// the grant scanner the rows may never have been written.
#[derive(Debug, Default)]
pub struct ScheduledRefreshes {
    refreshes: Vec<(String, String, String)>,
    yielded_queues: Vec<(String, String)>,
    request_writes: Vec<RequestRowWrite>,
}

impl ScheduledRefreshes {
    pub(crate) fn contains(&self, tenant: &str, queue_key: &str) -> bool {
        self.refreshes
            .iter()
            .any(|(t, q, _)| t == tenant && q == queue_key)
    }

    pub(crate) fn record(&mut self, tenant: &str, queue_key: &str, task_group: &str) {
        self.refreshes.push((
            tenant.to_string(),
            queue_key.to_string(),
            task_group.to_string(),
        ));
    }

    /// Task groups that received an index row in this batch.
    pub fn task_groups(&self) -> impl Iterator<Item = &str> {
        self.refreshes.iter().map(|(_, _, g)| g.as_str())
    }

    pub(crate) fn record_yield(&mut self, tenant: &str, queue_key: &str) {
        let entry = (tenant.to_string(), queue_key.to_string());
        if !self.yielded_queues.contains(&entry) {
            self.yielded_queues.push(entry);
        }
    }

    /// `(tenant, queue)` pairs on which a chain in this batch yielded a free
    /// slot to waiting jobs.
    pub(crate) fn yielded_queues(&self) -> impl Iterator<Item = (&str, &str)> {
        self.yielded_queues
            .iter()
            .map(|(t, q)| (t.as_str(), q.as_str()))
    }

    /// Hold the tracker of a request row written into this batch.
    pub(crate) fn track_request_write(&mut self, write: RequestRowWrite) {
        if write.is_tracked() {
            self.request_writes.push(write);
        }
    }

    /// The batch has committed: its request rows are visible to every read
    /// that starts from now on.
    pub(crate) fn confirm_request_writes(&self) {
        for write in &self.request_writes {
            write.confirm();
        }
    }
}

/// RAII guard over the in-memory concurrency reservations one enqueue makes
/// before its batch is durable.
///
/// `handle_enqueue` reserves a slot in the in-memory holder set before any
/// durable write, and the chain then awaits further reads and finally the
/// commit. If the enqueue future is dropped at any of those awaits (the
/// client gave up on the RPC) the reservation would otherwise survive with
/// no durable holder row behind it, blocking the slot until the drift pass
/// notices. The chain walker records each reservation here as it is made;
/// on a normal exit the caller `disarm`s the guard (keeping the grants for
/// logging after a commit, or rolling them back after a failed one), and if
/// the future is dropped or panics instead, `Drop` queues every recorded
/// tuple for the holder reconciler, which point-reads the durable row and
/// releases the reservation when no row exists.
pub(crate) struct PendingEnqueueGrantGuard<'a> {
    concurrency: &'a ConcurrencyManager,
    tenant: &'a str,
    grants: Vec<(String, String)>,
    armed: bool,
}

impl<'a> PendingEnqueueGrantGuard<'a> {
    pub(crate) fn new(concurrency: &'a ConcurrencyManager, tenant: &'a str) -> Self {
        Self {
            concurrency,
            tenant,
            grants: Vec::new(),
            armed: true,
        }
    }

    /// The `(queue, task_id)` reservations recorded so far, for the chain
    /// walker to append to.
    pub(crate) fn grants_mut(&mut self) -> &mut Vec<(String, String)> {
        &mut self.grants
    }

    /// Neutralize the guard and hand its reservations back. After a commit
    /// they are backed by durable rows; after a failed commit the caller
    /// rolls them back itself.
    pub(crate) fn disarm(&mut self) -> Vec<(String, String)> {
        self.armed = false;
        std::mem::take(&mut self.grants)
    }
}

impl Drop for PendingEnqueueGrantGuard<'_> {
    fn drop(&mut self) {
        if !self.armed || self.grants.is_empty() {
            return;
        }
        tracing::warn!(
            tenant = %self.tenant,
            count = self.grants.len(),
            "enqueue future dropped/panicked with pending concurrency grants; queueing reconciliation"
        );
        for (queue, task_id) in std::mem::take(&mut self.grants) {
            self.concurrency
                .request_reconciliation(self.tenant.to_string(), queue, task_id);
        }
    }
}

/// Parameters for creating limit-processing tasks.
/// Bundles the many fields needed by `enqueue_limit_task_at_index` into a single struct.
pub(crate) struct LimitTaskParams<'a> {
    pub tenant: &'a str,
    pub task_id: &'a str,
    pub job_id: &'a str,
    pub attempt_number: u32,
    pub relative_attempt_number: u32,
    pub limit_index: usize,
    pub limits: &'a [Limit],
    pub priority: u8,
    /// The job's user-requested start time. This is the `start_time_ms`
    /// component baked into every `task_key` / `concurrency_request_key` this
    /// chain step writes (so the broker orders the task by its logical schedule)
    /// AND the predicate for "is this future-scheduled?" (`scheduled_at_ms >
    /// now_ms` ⇒ write a `Task::RequestTicket` at that future time). It is
    /// persisted as `start_time_ms` on `EnqueueTask` so `process_grants` can
    /// skip future-dated requests on resume. A chain *resume* keeps the job's
    /// original schedule here — the tombstone dodge lives in `task_key_epoch_ms`.
    pub scheduled_at_ms: i64,
    /// Write-time disambiguator for the trailing `epoch_ms` of every `task_key`
    /// this chain step writes. It does NOT affect broker ordering; it only makes
    /// a rewritten task_key unique versus the broker ack-tombstone left by an
    /// earlier ack-delete at the same `(start_time_ms, …)`. For a fresh chain
    /// head use `now_ms`; for a rewrite of a just-deleted predecessor use
    /// `now_ms.max(parent_epoch_ms + 1)`. See
    /// `project_broker_tombstone_chain_continuation` and the precedent in
    /// `handle_request_ticket` (dequeue.rs).
    pub task_key_epoch_ms: i64,
    pub now_ms: i64,
    /// The job's enqueue time, recorded on every task and request row the
    /// chain writes so their readers can locate the job's drain rows. `None`
    /// when the caller does not know it.
    pub job_enqueue_time_ms: Option<i64>,
    pub held_queues: Vec<String>,
    pub task_group: &'a str,
    /// When true, skip try_reserve and always go through the request queue.
    /// Used for retry scheduling where the old holder is still in-memory (released post-commit).
    /// This matches the Alloy model's completeFailureRetryReleaseTicket which creates a
    /// TicketRequest, not an immediate holder.
    pub skip_try_reserve: bool,
    /// The record shared by every chain walked into the same write batch,
    /// so a floating queue's refresh is scheduled once per batch.
    pub scheduled_refreshes: &'a mut ScheduledRefreshes,
}

/// Result of walking a job's remaining limits.
pub(crate) struct LimitTaskWriteResult {
    /// In-memory grants made while walking the chain. Callers must roll these
    /// back if their surrounding durable write fails.
    pub grants: Vec<(String, String)>,
    /// The task row this walk wrote (`RunAttempt`, `CheckRateLimit`, or
    /// future `RequestTicket`). `None` means the walk parked on a durable
    /// concurrency request instead.
    pub written_task: Option<WrittenTask>,
}

/// A task row a chain walk put into its batch.
#[derive(Debug, Clone)]
pub(crate) struct WrittenTask {
    /// The row's full key, for the caller to report to the task broker.
    pub key: Vec<u8>,
    /// The start time the key carries.
    pub start_time_ms: i64,
}

/// Whether a concurrency grant was obtained or the job was queued for later.
enum GrantResult {
    /// Slot granted immediately; caller should advance to the next limit.
    Granted,
    /// Not granted; a RequestTicket/request was written. Caller should return.
    Queued { written_task: Option<WrittenTask> },
}

/// Process the outcome of a `handle_enqueue` call, updating shared loop state.
/// Returns `Granted` if the caller should continue to the next limit, or `Queued`
/// if the caller should return early.
fn record_grant_outcome(
    outcome: Option<RequestTicketOutcome>,
    queue_key: &str,
    scheduled_at_ms: i64,
    grants: &mut Vec<(String, String)>,
    current_task_id: &str,
    current_held_queues: &mut Vec<String>,
    current_index: &mut usize,
) -> GrantResult {
    match outcome {
        None | Some(RequestTicketOutcome::GrantedImmediately { .. }) => {
            // Slot granted (or no limit existed) — record the grant and
            // continue. `handle_enqueue`'s `GrantedImmediately` path only
            // writes the holder DB key; the `RunAttempt` `task_key` is
            // written exactly once by the outer loop's terminal "no more
            // limits" branch, carrying the full accumulated `held_queues`.
            // This guarantees the broker can never observe a `RunAttempt`
            // with a partial `held_queues`, which would otherwise let a
            // worker complete a task and under-release holders.
            //
            // Crucially, `current_task_id` is NOT cycled here. The chained
            // cleanup paths (handle_check_rate_limit, handle_run_attempt) all
            // release holders by `concurrency_holder_key(tenant, queue,
            // <chained_task_id>)`, so every holder we accumulate across the
            // limit chain must share one task_id — the one carried forward to
            // the final RunAttempt / CheckRateLimit task. Cycling here left
            // earlier-granted holders orphaned and produced leaked slots on
            // outcome release.
            grants.push((queue_key.to_string(), current_task_id.to_string()));
            current_held_queues.push(queue_key.to_string());
            *current_index += 1;
            GrantResult::Granted
        }
        Some(RequestTicketOutcome::TicketRequested { .. }) => {
            // Not granted - a request/RequestTicket was already written by
            // handle_enqueue. Stop processing further limits; remaining ones
            // will be applied when the queued request is granted later.
            GrantResult::Queued { written_task: None }
        }
        Some(RequestTicketOutcome::FutureRequestTaskWritten { task_key, .. }) => {
            GrantResult::Queued {
                written_task: Some(WrittenTask {
                    key: task_key,
                    start_time_ms: scheduled_at_ms,
                }),
            }
        }
    }
}

/// What [`JobStoreShard::replace_job_status`] wrote.
pub(crate) struct JobStatusWrite {
    /// The background-action gauge change the write applied, if any.
    pub background_action_transition: Option<BackgroundActionMetricTransition>,
    /// The written record's [`JobStatus::highest_attempt`]: the bound the
    /// caller gave, or the previous record's when that was higher.
    pub highest_attempt: Option<u32>,
}

impl JobStoreShard {
    /// Enqueue a new job with optional limits (concurrency and/or rate limits).
    /// The payload is stored as raw bytes (MessagePack-encoded by the client).
    ///
    /// When the caller provides an explicit job ID, uses a transaction with optimistic
    /// concurrency control to atomically check for duplicates and write the job.
    /// When no ID is provided (auto-generated UUID), uses a faster WriteBatch path
    /// since UUID collisions are not a concern.
    #[allow(clippy::too_many_arguments)]
    #[tracing::instrument(skip_all, fields(shard = %self.name))]
    pub async fn enqueue(
        &self,
        tenant: &str,
        id: Option<String>,
        priority: u8,
        start_at_ms: i64,
        retry_policy: Option<RetryPolicy>,
        payload: Vec<u8>,
        limits: Vec<Limit>,
        metadata: Option<Vec<(String, String)>>,
        task_group: &str,
    ) -> Result<String, JobStoreShardError> {
        if let Some(user_id) = id {
            self.enqueue_with_dedup(
                tenant,
                user_id,
                priority,
                start_at_ms,
                retry_policy,
                payload,
                limits,
                metadata,
                task_group,
            )
            .await
        } else {
            let job_id = Uuid::new_v4().to_string();
            self.enqueue_batch(
                tenant,
                &job_id,
                priority,
                start_at_ms,
                retry_policy,
                payload,
                limits,
                metadata,
                task_group,
            )
            .await?;
            Ok(job_id)
        }
    }

    /// Fast-path enqueue using WriteBatch for auto-generated job IDs.
    /// No transaction overhead since UUID collisions are not a concern.
    #[allow(clippy::too_many_arguments)]
    async fn enqueue_batch(
        &self,
        tenant: &str,
        job_id: &str,
        priority: u8,
        start_at_ms: i64,
        retry_policy: Option<RetryPolicy>,
        payload: Vec<u8>,
        limits: Vec<Limit>,
        metadata: Option<Vec<(String, String)>>,
        task_group: &str,
    ) -> Result<(), JobStoreShardError> {
        let mut batch = WriteBatch::new();
        let mut scheduled_refreshes = ScheduledRefreshes::default();
        let background_action_metadata = metadata.clone().unwrap_or_default();
        let mut grant_guard = PendingEnqueueGrantGuard::new(&self.concurrency, tenant);
        let task_key = self
            .write_enqueue_data(
                &mut DbWriteBatcher::new(&self.db, &mut batch),
                &mut scheduled_refreshes,
                grant_guard.grants_mut(),
                tenant,
                job_id,
                priority,
                start_at_ms,
                retry_policy,
                payload,
                limits,
                metadata,
                task_group,
            )
            .await?;

        // Include counter in the same batch for efficiency
        if let Err(e) =
            self.increment_total_jobs_counter(&mut DbWriteBatcher::new(&self.db, &mut batch))
        {
            self.rollback_grants(tenant, &grant_guard.disarm());
            self.rollback_background_action_queue_counter_transition(
                tenant,
                task_group,
                None,
                JobStatusKind::Scheduled,
                &background_action_metadata,
            );
            return Err(e);
        }

        // Two-phase DST event: emit before write for correct causal ordering,
        // confirm after write succeeds, cancel if write fails.
        let write_op = dst_events::next_write_op();
        dst_events::emit_pending(
            DstEvent::JobEnqueued {
                tenant: tenant.to_string(),
                job_id: job_id.to_string(),
            },
            write_op,
        );

        // The task row becomes visible to broker scans before the write is
        // durable; tell the broker first so such a scan buffers it.
        if let Some(key) = &task_key {
            self.brokers.expect_task_written(key);
        }
        if let Err(e) = self
            .db
            .write_with_options(
                batch,
                &WriteOptions {
                    await_durable: true,
                    ..Default::default()
                },
            )
            .await
        {
            dst_events::cancel_write(write_op);
            self.rollback_grants(tenant, &grant_guard.disarm());
            self.rollback_background_action_queue_counter_transition(
                tenant,
                task_group,
                None,
                JobStatusKind::Scheduled,
                &background_action_metadata,
            );
            return Err(e.into());
        }
        let grants = grant_guard.disarm();
        dst_events::confirm_write(write_op);
        self.mark_refresh_pending_groups(scheduled_refreshes.task_groups());
        self.request_grants_for_yielded_queues(&scheduled_refreshes);

        self.finish_enqueue(tenant, job_id, task_group, task_key.as_deref(), &grants)
            .await
    }

    /// Transaction-path enqueue for user-provided job IDs that need deduplication.
    /// Uses SerializableSnapshot to atomically check for duplicates and write.
    #[allow(clippy::too_many_arguments)]
    async fn enqueue_with_dedup(
        &self,
        tenant: &str,
        job_id: String,
        priority: u8,
        start_at_ms: i64,
        retry_policy: Option<RetryPolicy>,
        payload: Vec<u8>,
        limits: Vec<Limit>,
        metadata: Option<Vec<(String, String)>>,
        task_group: &str,
    ) -> Result<String, JobStoreShardError> {
        retry_on_txn_conflict("enqueue", || {
            self.enqueue_txn(
                tenant,
                &job_id,
                priority,
                start_at_ms,
                retry_policy.clone(),
                payload.clone(),
                limits.clone(),
                metadata.clone(),
                task_group,
            )
        })
        .await?;
        Ok(job_id)
    }

    /// Inner transaction-based enqueue for a single attempt.
    #[allow(clippy::too_many_arguments)]
    async fn enqueue_txn(
        &self,
        tenant: &str,
        job_id: &str,
        priority: u8,
        start_at_ms: i64,
        retry_policy: Option<RetryPolicy>,
        payload: Vec<u8>,
        limits: Vec<Limit>,
        metadata: Option<Vec<(String, String)>>,
        task_group: &str,
    ) -> Result<(), JobStoreShardError> {
        // Start a transaction with SerializableSnapshot isolation for conflict detection
        let txn = self.db.begin(IsolationLevel::SerializableSnapshot).await?;
        let background_action_metadata = metadata.clone().unwrap_or_default();

        // [SILO-ENQ-1] If caller provided an id, ensure it doesn't already exist
        let info_key = job_info_key(tenant, job_id);
        if txn.get(&info_key).await?.is_some() {
            return Err(JobStoreShardError::JobAlreadyExists(job_id.to_string()));
        }

        let mut scheduled_refreshes = ScheduledRefreshes::default();
        let mut grant_guard = PendingEnqueueGrantGuard::new(&self.concurrency, tenant);
        let task_key = self
            .write_enqueue_data(
                &mut TxnWriter(&txn),
                &mut scheduled_refreshes,
                grant_guard.grants_mut(),
                tenant,
                job_id,
                priority,
                start_at_ms,
                retry_policy,
                payload,
                limits,
                metadata,
                task_group,
            )
            .await?;

        // Include counter in the transaction (unmark_write excludes it from conflict detection)
        if let Err(e) = self.increment_total_jobs_counter(&mut TxnWriter(&txn)) {
            self.rollback_grants(tenant, &grant_guard.disarm());
            self.rollback_background_action_queue_counter_transition(
                tenant,
                task_group,
                None,
                JobStatusKind::Scheduled,
                &background_action_metadata,
            );
            return Err(e);
        }

        // Two-phase DST event: emit before commit for correct causal ordering,
        // confirm after commit succeeds, cancel if commit fails.
        let write_op = dst_events::next_write_op();
        dst_events::emit_pending(
            DstEvent::JobEnqueued {
                tenant: tenant.to_string(),
                job_id: job_id.to_string(),
            },
            write_op,
        );

        // Commit durable state — commit_with_options with await_durable:true blocks
        // until the WAL is flushed to object storage, so no separate flush is needed.
        // The task row becomes visible to broker scans before that; tell the
        // broker first so such a scan buffers it.
        if let Some(key) = &task_key {
            self.brokers.expect_task_written(key);
        }
        if let Err(e) = txn
            .commit_with_options(&WriteOptions {
                await_durable: true,
                ..Default::default()
            })
            .await
        {
            dst_events::cancel_write(write_op);
            self.rollback_grants(tenant, &grant_guard.disarm());
            self.rollback_background_action_queue_counter_transition(
                tenant,
                task_group,
                None,
                JobStatusKind::Scheduled,
                &background_action_metadata,
            );
            return Err(e.into());
        }
        let grants = grant_guard.disarm();
        dst_events::confirm_write(write_op);
        self.mark_refresh_pending_groups(scheduled_refreshes.task_groups());
        self.request_grants_for_yielded_queues(&scheduled_refreshes);

        self.finish_enqueue(tenant, job_id, task_group, task_key.as_deref(), &grants)
            .await
    }

    /// Write all enqueue data (job info, metadata, status, limit tasks) to the writer.
    /// Shared between the WriteBatch and transaction enqueue paths.
    ///
    /// In-memory concurrency grants made by the limit chain are appended to
    /// `grants` as they happen, so the caller's `PendingEnqueueGrantGuard`
    /// sees every reservation the moment it exists. On `Err` the chain has
    /// already rolled back its own grants and `grants` is unchanged.
    ///
    /// Returns the key of the task row the limit chain wrote, or `None`
    /// when the chain parked on a concurrency request and wrote no task
    /// row. The key carries the start time the row is keyed at:
    /// `start_at_ms`, or the current time for an immediate enqueue
    /// (`start_at_ms <= 0`).
    #[allow(clippy::too_many_arguments)]
    async fn write_enqueue_data<W: WriteBatcher>(
        &self,
        writer: &mut W,
        scheduled_refreshes: &mut ScheduledRefreshes,
        grants: &mut Vec<(String, String)>,
        tenant: &str,
        job_id: &str,
        priority: u8,
        start_at_ms: i64,
        retry_policy: Option<RetryPolicy>,
        payload: Vec<u8>,
        limits: Vec<Limit>,
        metadata: Option<Vec<(String, String)>>,
        task_group: &str,
    ) -> Result<Option<Vec<u8>>, JobStoreShardError> {
        let now_ms = now_epoch_ms();

        let job = JobInfo {
            id: job_id.to_string(),
            priority,
            enqueue_time_ms: start_at_ms,
            payload,
            retry_policy,
            metadata: metadata.unwrap_or_default(),
            limits,
            task_group: task_group.to_string(),
        };
        let job_value = encode_job_info(&job);

        let first_task_id = Uuid::new_v4().to_string();
        let effective_start_at_ms = if start_at_ms <= 0 {
            now_ms
        } else {
            start_at_ms
        };

        // [SILO-ENQ-2] Create job with status Scheduled, with next attempt time
        let mut job_status = JobStatus::scheduled(now_ms, effective_start_at_ms, 1);
        job_status.enqueue_time_ms = Some(job.enqueue_time_ms);
        job_status.priority = Some(job.priority);
        let job_status_kind = job_status.kind;

        let drain_writes = self.concurrency.drain_rows().writes();
        writer.put(job_info_key(tenant, job_id), &job_value)?;
        if drain_writes == DrainRowWrites::Maintain {
            writer.put(
                drain_info_key(tenant, job.enqueue_time_ms, job_id),
                &job_value,
            )?;
        }
        writer.put(idx_enqueue_time_key(tenant, start_at_ms, job_id), [])?;

        // Maintain metadata secondary index
        let metadata_value = MetadataIndexValue::new(job.enqueue_time_ms).encode();
        for (mk, mv) in &job.metadata {
            let mkey = idx_metadata_key(tenant, mk, mv, job_id);
            writer.put(&mkey, &metadata_value)?;
        }

        Self::write_job_status_with_index_and_metadata(
            writer,
            tenant,
            job_id,
            job_status,
            drain_writes,
        )?;

        let written_task = self
            .enqueue_limit_task_at_index_into(
                writer,
                grants,
                LimitTaskParams {
                    tenant,
                    task_id: &first_task_id,
                    job_id,
                    attempt_number: 1,
                    relative_attempt_number: 1,
                    limit_index: 0,
                    limits: &job.limits,
                    priority,
                    // Fresh enqueue: the task_key starts at the job's schedule. If
                    // the job is future-scheduled (`start_at_ms > now_ms`) the
                    // resulting `RequestTicket` lands at the future time so the
                    // broker picks it up exactly then. Use `effective_start_at_ms`
                    // (not the raw `start_at_ms`) so an immediate enqueue
                    // (`start_at_ms <= 0`) keys the task at `now_ms` — matching the
                    // `effective_start_at_ms` the JobStatus stores and the import
                    // path, so identity lookups never have to fall back to time=0.
                    // Fresh chain head → epoch is just the write time; no
                    // predecessor tombstone to dodge.
                    scheduled_at_ms: effective_start_at_ms,
                    task_key_epoch_ms: now_ms,
                    now_ms,
                    job_enqueue_time_ms: Some(job.enqueue_time_ms),
                    held_queues: Vec::new(),
                    task_group,
                    skip_try_reserve: false,
                    scheduled_refreshes,
                },
            )
            .await?;
        self.apply_background_action_queue_counter_transition(
            tenant,
            task_group,
            None,
            job_status_kind,
            &job.metadata,
        );
        Ok(written_task.map(|task| task.key))
    }

    /// Complete an enqueue after successful write/commit and DST event emission.
    /// Confirms and logs grants and tells the broker for the given task group
    /// about the task row at `task_key`: a due task wakes it, a future-dated
    /// one lowers its recorded next-ready time. With no task row (the job
    /// parked on a concurrency request) the broker is only woken.
    pub(crate) async fn finish_enqueue(
        &self,
        tenant: &str,
        job_id: &str,
        task_group: &str,
        task_key: Option<&[u8]>,
        grants: &[(String, String)],
    ) -> Result<(), JobStoreShardError> {
        for (queue, task_id) in grants {
            self.concurrency.confirm_grant(tenant, queue, task_id);
            let span = info_span!("concurrency.grant", queue = %queue, task_id = %task_id, job_id = %job_id, attempt = 1u32, source = "immediate");
            let _g = span.enter();
            debug!("granted concurrency slot immediately");
        }

        match task_key {
            Some(key) => self.brokers.notify_task_written(key),
            None => self.brokers.wakeup(task_group),
        }

        Ok(())
    }

    /// Rollback in-memory concurrency grants after a failed write/commit.
    pub(crate) fn rollback_grants(&self, tenant: &str, grants: &[(String, String)]) {
        for (queue, task_id) in grants {
            self.concurrency.rollback_grant(tenant, queue, task_id);
        }
    }

    /// Enqueue a task to begin processing limits starting at `limit_index`.
    ///
    /// This is the unified function for creating limit-processing tasks, used by:
    /// - Initial enqueue (starts at index 0)
    /// - Retry scheduling (starts at index 0 with empty held_queues)
    /// - Subsequent limit processing after passing a rate limit (in dequeue)
    ///
    /// For concurrency limits (regular and floating), this tries immediate grant as an
    /// optimization. If granted, it proceeds to the next limit (iteratively).
    ///
    /// Returns all grants made for potential rollback if DB write fails, plus
    /// the task row this walk wrote, if it wrote one: its key and start time.
    ///
    /// **Error semantics:** if the walk errors mid-chain (e.g. a db.get for
    /// floating-limit state fails between an immediate grant and the next
    /// limit), any in-memory reservations made up to that point are released
    /// here before the error is returned. Callers therefore see either
    /// `Ok(grants)` — every entry is a live in-memory reservation paired with
    /// a pending batch write — or `Err(_)` with no leftover in-memory state to
    /// clean up. This avoids leaking holders when an interior `?` fires after
    /// a successful `try_reserve` but before the batch commits.
    pub(crate) async fn enqueue_limit_task_at_index<W: WriteBatcher>(
        &self,
        writer: &mut W,
        params: LimitTaskParams<'_>,
    ) -> Result<LimitTaskWriteResult, JobStoreShardError> {
        let mut grants: Vec<(String, String)> = Vec::new();
        let written_task = self
            .enqueue_limit_task_at_index_into(writer, &mut grants, params)
            .await?;
        Ok(LimitTaskWriteResult {
            grants,
            written_task,
        })
    }

    /// `enqueue_limit_task_at_index` writing its grants into a caller-owned
    /// vector instead of a fresh one, so a caller holding the vector inside
    /// a cancellation guard observes each reservation as soon as it is made.
    /// Entries already in `grants` are left alone; on `Err` the entries this
    /// walk appended are rolled back and removed again, so `grants` holds
    /// only live reservations whichever way the walk ends.
    pub(crate) async fn enqueue_limit_task_at_index_into<W: WriteBatcher>(
        &self,
        writer: &mut W,
        grants: &mut Vec<(String, String)>,
        params: LimitTaskParams<'_>,
    ) -> Result<Option<WrittenTask>, JobStoreShardError> {
        // Save the tenant ref so we can roll back grants if walk_limit_chain errors.
        // (references are Copy, so this doesn't conflict with moving `params`.)
        let tenant_for_rollback: &str = params.tenant;
        let first_new_grant = grants.len();
        match self.walk_limit_chain(writer, params, grants).await {
            Ok(written_task) => Ok(written_task),
            Err(e) => {
                for (queue, task_id) in grants.drain(first_new_grant..) {
                    self.concurrency
                        .rollback_grant(tenant_for_rollback, &queue, &task_id);
                }
                Err(e)
            }
        }
    }

    /// Inner loop body for `enqueue_limit_task_at_index`. Pushes successful
    /// in-memory grants to `grants` as it goes. Returns `Ok(_)` on normal
    /// completion (the caller hands `grants` back to its caller), with the
    /// task row the walk wrote when it wrote one, or
    /// `Err(_)` with `grants` containing whatever was accumulated up to the
    /// failure point — the outer wrapper rolls those back before returning the
    /// error.
    async fn walk_limit_chain<W: WriteBatcher>(
        &self,
        writer: &mut W,
        params: LimitTaskParams<'_>,
        grants: &mut Vec<(String, String)>,
    ) -> Result<Option<WrittenTask>, JobStoreShardError> {
        let LimitTaskParams {
            tenant,
            task_id,
            job_id,
            attempt_number,
            relative_attempt_number,
            limit_index,
            limits,
            priority,
            scheduled_at_ms,
            task_key_epoch_ms,
            now_ms,
            job_enqueue_time_ms,
            held_queues,
            task_group,
            skip_try_reserve,
            scheduled_refreshes,
        } = params;
        // Walk limits in the order the client provided them — silo no longer
        // reorders. `current_index` and the `limit_index` stored in
        // `CheckRateLimit` tasks are direct indices into `limits`, so
        // dequeue's `limit_index + 1` continuation lands on the next entry.
        // Clients are responsible for ordering their limits such that a
        // tighter `Concurrency` limit precedes any `FloatingConcurrency` that
        // would otherwise grant a leasable slot bypassing it.
        let mut current_index = limit_index;
        let mut current_held_queues = held_queues;
        let current_task_id = task_id.to_string();
        // `skip_try_reserve` is a retry-only knob (see the lease.rs retry
        // path): the old holder is still in-memory and the retry must go
        // through the request queue. It applies to the *first* limit the
        // walker touches, not every limit in the chain. Today the first
        // limit's `handle_enqueue` with `skip_try_reserve = true` is
        // guaranteed to write a TicketRequested and exit the loop, so any
        // value we leave in here for subsequent iterations is dead. But if
        // a future ordering ever lets the walker step past that first
        // limit while `skip_try_reserve` is still true, every downstream
        // concurrency limit would silently bypass its reservation —
        // exactly the bug class this PR is trying to close. Consume the
        // flag after every `handle_enqueue` so the dead-code property
        // becomes a compile-checked invariant.
        let mut skip_try_reserve = skip_try_reserve;

        loop {
            if current_index >= limits.len() {
                // No more limits - enqueue RunAttempt
                let run_task = Task::RunAttempt {
                    id: current_task_id,
                    tenant: tenant.to_string(),
                    job_id: job_id.to_string(),
                    attempt_number,
                    relative_attempt_number,
                    held_queues: current_held_queues,
                    task_group: task_group.to_string(),
                };
                let key = put_task(
                    writer,
                    task_group,
                    scheduled_at_ms,
                    priority,
                    job_id,
                    attempt_number,
                    task_key_epoch_ms,
                    &run_task,
                    job_enqueue_time_ms,
                )?;
                return Ok(Some(WrittenTask {
                    key,
                    start_time_ms: scheduled_at_ms,
                }));
            }

            match &limits[current_index] {
                Limit::Concurrency(cl) => {
                    // Try immediate grant for concurrency limits
                    let mut outcome = self
                        .concurrency
                        .handle_enqueue(
                            &self.db,
                            &self.get_range(),
                            writer,
                            tenant,
                            &current_task_id,
                            job_id,
                            priority,
                            scheduled_at_ms,
                            task_key_epoch_ms,
                            now_ms,
                            std::slice::from_ref(cl),
                            task_group,
                            attempt_number,
                            relative_attempt_number,
                            std::mem::replace(&mut skip_try_reserve, false),
                            current_index as u32,
                            &current_held_queues,
                            limits,
                            job_enqueue_time_ms,
                        )
                        .await?;

                    if let Some(RequestTicketOutcome::TicketRequested { yielded, write, .. }) =
                        outcome.as_mut()
                    {
                        scheduled_refreshes.track_request_write(std::mem::take(write));
                        if *yielded {
                            scheduled_refreshes.record_yield(tenant, &cl.key);
                        }
                    }

                    // Cache the resolved limit for the query system
                    self.concurrency.cache_queue_limit(
                        tenant,
                        &cl.key,
                        cl.max_concurrency,
                        crate::concurrency::ConcurrencyLimitType::Fixed,
                    );

                    match record_grant_outcome(
                        outcome,
                        &cl.key,
                        scheduled_at_ms,
                        grants,
                        &current_task_id,
                        &mut current_held_queues,
                        &mut current_index,
                    ) {
                        GrantResult::Granted => {}
                        GrantResult::Queued { written_task } => {
                            // No partial RunAttempt task is written before a
                            // queued concurrency gate; if this was a future
                            // RequestTicket, report its concrete task key.
                            return Ok(written_task);
                        }
                    }
                }

                Limit::FloatingConcurrency(fl) => {
                    // Get/create floating limit state and maybe schedule refresh
                    // A refresh this batch already scheduled is invisible to
                    // durable reads: the row would read as stale again from
                    // every later walk into the same batch, and a cold-path
                    // create would overwrite the batch's flag on commit.
                    let already_scheduled = scheduled_refreshes.contains(tenant, &fl.key);
                    let state = if already_scheduled {
                        self.floating_limit_state_or_default(writer, tenant, fl)
                            .await?
                    } else {
                        self.get_or_create_floating_limit_state(writer, tenant, fl)
                            .await?
                    };
                    let refresh_ready =
                        !already_scheduled && self.floating_limit_refresh_ready(&state, now_ms);

                    // Try immediate grant using current max concurrency
                    let current_max = state.current_max_concurrency();
                    let temp_cl = crate::job::ConcurrencyLimit {
                        key: fl.key.clone(),
                        max_concurrency: current_max,
                    };

                    let mut outcome = self
                        .concurrency
                        .handle_enqueue(
                            &self.db,
                            &self.get_range(),
                            writer,
                            tenant,
                            &current_task_id,
                            job_id,
                            priority,
                            scheduled_at_ms,
                            task_key_epoch_ms,
                            now_ms,
                            std::slice::from_ref(&temp_cl),
                            task_group,
                            attempt_number,
                            relative_attempt_number,
                            std::mem::replace(&mut skip_try_reserve, false),
                            current_index as u32,
                            &current_held_queues,
                            limits,
                            job_enqueue_time_ms,
                        )
                        .await?;

                    if let Some(RequestTicketOutcome::TicketRequested { yielded, write, .. }) =
                        outcome.as_mut()
                    {
                        scheduled_refreshes.track_request_write(std::mem::take(write));
                        if *yielded {
                            scheduled_refreshes.record_yield(tenant, &fl.key);
                        }
                    }

                    // Cache the resolved floating limit for the query system
                    self.concurrency.cache_queue_limit(
                        tenant,
                        &fl.key,
                        current_max,
                        crate::concurrency::ConcurrencyLimitType::Floating,
                    );

                    // The in-memory reservation `handle_enqueue` made is
                    // recorded in `grants` before any further await, so an
                    // error or cancellation during the waiter probe below is
                    // rolled back or reconciled like any other chain exit.
                    let mut has_waiters =
                        matches!(outcome, Some(RequestTicketOutcome::TicketRequested { .. }));
                    let grant_result = record_grant_outcome(
                        outcome,
                        &fl.key,
                        scheduled_at_ms,
                        grants,
                        &current_task_id,
                        &mut current_held_queues,
                        &mut current_index,
                    );

                    if refresh_ready && !has_waiters {
                        let probed = async {
                            if let Some(hook) = self.floating_waiter_scan_hook_for_test() {
                                hook().await?;
                            }
                            self.has_waiting_concurrency_requests(tenant, &fl.key).await
                        }
                        .await;
                        if let Some(m) = &self.metrics {
                            let result = match &probed {
                                Ok(true) => FloatingWaiterProbeResult::Waiters,
                                Ok(false) => FloatingWaiterProbeResult::None,
                                Err(_) => FloatingWaiterProbeResult::Error,
                            };
                            m.record_floating_waiter_probe(&self.name, result);
                        }
                        has_waiters = probed?;
                    }
                    if refresh_ready
                        && self.maybe_schedule_floating_limit_refresh(
                            writer,
                            tenant,
                            &fl.key,
                            &state,
                            now_ms,
                            task_group,
                            has_waiters,
                        )?
                    {
                        scheduled_refreshes.record(tenant, &fl.key, task_group);
                    }

                    match grant_result {
                        GrantResult::Granted => {}
                        GrantResult::Queued { written_task } => {
                            // See the Concurrency branch comment: holder-only
                            // grants continue, queued gates stop the walk.
                            return Ok(written_task);
                        }
                    }
                }

                Limit::RateLimit(rl) => {
                    // Rate limits don't have immediate grant - create CheckRateLimit task
                    let task = Task::CheckRateLimit {
                        task_id: current_task_id,
                        tenant: tenant.to_string(),
                        job_id: job_id.to_string(),
                        attempt_number,
                        relative_attempt_number,
                        limit_index: current_index as u32,
                        rate_limit: GubernatorRateLimitData::from(rl),
                        retry_count: 0,
                        started_at_ms: now_ms,
                        priority,
                        held_queues: current_held_queues,
                        task_group: task_group.to_string(),
                    };
                    let key = put_task(
                        writer,
                        task_group,
                        scheduled_at_ms,
                        priority,
                        job_id,
                        attempt_number,
                        task_key_epoch_ms,
                        &task,
                        job_enqueue_time_ms,
                    )?;
                    return Ok(Some(WrittenTask {
                        key,
                        start_time_ms: scheduled_at_ms,
                    }));
                }
            }
        }
    }

    /// Update job status and maintain secondary indexes.
    pub(crate) async fn set_job_status_with_index<W: WriteBatcher>(
        &self,
        writer: &mut W,
        tenant: &str,
        job_id: &str,
        new_status: JobStatus,
        job_metric_info: Option<&JobView>,
    ) -> Result<Option<BackgroundActionMetricTransition>, JobStoreShardError> {
        self.set_job_status_with_index_opts(
            writer,
            tenant,
            job_id,
            new_status,
            None,
            job_metric_info,
        )
        .await
    }

    /// Update job status with optional row TTL on the new status/index records.
    ///
    /// When `expire_ts` is `Some`, the new `JOB_STATUS`, `IDX_STATUS_TIME`, and
    /// `IDX_STATUS_ENQUEUE_TIME` rows are written with a SlateDB TTL expiring at
    /// `expire_ts` (epoch ms).
    /// Used by the terminal-job expiration path; pass `None` everywhere else.
    ///
    /// `job_metric_info` is an optional `JobView` reference supplied by the
    /// caller when one is already in scope. When provided, it short-circuits
    /// the `JOB_INFO` lookup that this helper would otherwise issue to derive
    /// the task_group and metadata needed for background-action queue gauges —
    /// the lookup is on the hot path for callers like dequeue and
    /// `report_attempt_outcome`. Callers without a `JobView` in scope pass
    /// `None` and the helper falls back to reading `JOB_INFO` itself.
    ///
    /// The new record carries the job's enqueue time and priority: from the
    /// previous status record when it has them, else from `job_metric_info`,
    /// else from the same single `JOB_INFO` read.
    ///
    /// The new record's [`JobStatus::highest_attempt`] is never below the
    /// previous record's. When `new_status` would lower it, the record is
    /// written with the previous bound as its `latest_attempt`, and the
    /// write is counted and logged. A record on either side that carries no
    /// bound is left alone.
    pub(crate) async fn set_job_status_with_index_opts<W: WriteBatcher>(
        &self,
        writer: &mut W,
        tenant: &str,
        job_id: &str,
        new_status: JobStatus,
        expire_ts: Option<i64>,
        job_metric_info: Option<&JobView>,
    ) -> Result<Option<BackgroundActionMetricTransition>, JobStoreShardError> {
        let written = self
            .replace_job_status(
                writer,
                tenant,
                job_id,
                new_status,
                expire_ts,
                job_metric_info,
                None,
            )
            .await?;
        Ok(written.background_action_transition)
    }

    /// [`Self::set_job_status_with_index_opts`], also reporting the attempt
    /// bound of the record it wrote.
    ///
    /// `job_enqueue_time_ms` is the job's enqueue time when the caller knows
    /// it without a `JobView`, from the task or lease row it is processing.
    /// With it (or `job_metric_info`) the previous status, and the `JobInfo`
    /// when it is needed, are read from the job's drain rows when those are
    /// readable.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn replace_job_status<W: WriteBatcher>(
        &self,
        writer: &mut W,
        tenant: &str,
        job_id: &str,
        mut new_status: JobStatus,
        expire_ts: Option<i64>,
        job_metric_info: Option<&JobView>,
        job_enqueue_time_ms: Option<i64>,
    ) -> Result<JobStatusWrite, JobStoreShardError> {
        let drain_rows = self.concurrency.drain_rows();
        let job_enqueue_time_ms =
            job_enqueue_time_ms.or(job_metric_info.map(JobView::enqueue_time_ms));
        // Delete old index entries if present
        let old_raw = self
            .get_drain_first(
                writer,
                DrainRow::Status,
                drain_rows.status_key(tenant, job_id, job_enqueue_time_ms),
                &job_status_key(tenant, job_id),
            )
            .await?;
        let old_status = if let Some(old_raw) = old_raw {
            let old = decode_job_status_owned(&old_raw)?;
            let old_ts = status_index_timestamp(&old);
            let old_time = idx_status_time_key(tenant, old.kind.as_str(), old_ts, job_id);
            writer.delete(&old_time)?;
            // Decrement old status counter
            writer.merge(
                tenant_status_counter_key(tenant, old.kind.as_str()),
                encode_counter(-1),
            )?;
            Some(old)
        } else {
            None
        };

        // Attempt rows are read by key up to the bound a status record
        // gives, so a record never carries a lower bound than the one it
        // replaces: a row above it would be left out of every read.
        if let Some(stored_bound) = old_status.as_ref().and_then(JobStatus::highest_attempt)
            && let Some(written_bound) = new_status.highest_attempt()
            && stored_bound > written_bound
        {
            new_status.latest_attempt = Some(stored_bound);
            if let Some(ref m) = self.metrics {
                m.record_job_attempt_bound_regression(&self.name);
            }
            tracing::warn!(
                tenant = %tenant,
                job_id = %job_id,
                stored_bound,
                written_bound,
                "status write carried a lower attempt bound than the stored record; kept the stored bound",
            );
        }

        let old_kind = old_status.as_ref().map(|old| old.kind);
        let new_kind = new_status.kind;
        let needs_background_action_counters =
            background_action_queue_counter_transition_is_relevant(old_kind, new_kind);
        let job_fields_from_old = old_status.as_ref().and_then(JobStatus::job_fields);
        let loaded_view = if job_metric_info.is_none()
            && (needs_background_action_counters || job_fields_from_old.is_none())
        {
            // A job that was not terminal has a drain info row; a terminal
            // one has none, so its info is read under the job id directly.
            let info_enqueue_time_ms = old_status
                .as_ref()
                .filter(|old| !old.is_terminal())
                .and_then(|old| old.enqueue_time_ms.or(job_enqueue_time_ms));
            self.get_drain_first(
                writer,
                DrainRow::Info,
                drain_rows.info_key(tenant, job_id, info_enqueue_time_ms),
                &job_info_key(tenant, job_id),
            )
            .await?
            .map(|raw| JobView::new(raw).map_err(|e| JobStoreShardError::Codec(e.to_string())))
            .transpose()?
        } else {
            None
        };
        let job_view = job_metric_info.or(loaded_view.as_ref());

        let job_fields = job_fields_from_old
            .or_else(|| job_view.map(|view| (view.enqueue_time_ms(), view.priority())));
        (new_status.enqueue_time_ms, new_status.priority) = job_fields.unzip();

        // The entry under the previous status leaves before the new one is
        // put, so a transition that keeps the same key (Scheduled to
        // Scheduled) ends with the put winning within the batch.
        if let (Some(old), Some((enqueue_time_ms, priority))) = (old_status.as_ref(), job_fields) {
            writer.delete(idx_status_enqueue_time_key(
                tenant,
                ListingSegment::from_status(old),
                priority,
                enqueue_time_ms,
                job_id,
            ))?;
            // Whether the old status got a moved-start entry depended on the
            // clock when it was written, so every status that could have had
            // one deletes its key.
            if moved_start_candidate(old, enqueue_time_ms) {
                writer.delete(idx_moved_start_key(
                    tenant,
                    priority,
                    enqueue_time_ms,
                    job_id,
                ))?;
            }
        }

        let derived_metric_info: Option<(String, Vec<(String, String)>)> =
            if needs_background_action_counters {
                job_view.map(|view| (view.task_group().to_string(), view.metadata()))
            } else {
                None
            };
        let background_action_transition =
            derived_metric_info.as_ref().map(|(task_group, metadata)| {
                BackgroundActionMetricTransition {
                    tenant: tenant.to_string(),
                    task_group: task_group.clone(),
                    old_status: old_kind,
                    new_status: new_kind,
                    metadata: metadata.clone(),
                }
            });
        if let Some((task_group, metadata)) = derived_metric_info.as_ref() {
            self.apply_background_action_queue_counter_transition(
                tenant, task_group, old_kind, new_kind, metadata,
            );
        }

        let highest_attempt = new_status.highest_attempt();
        if let Err(e) = Self::write_job_status_with_index_opts_and_metadata(
            writer,
            tenant,
            job_id,
            new_status,
            expire_ts,
            drain_rows.writes(),
        ) {
            if let Some((task_group, metadata)) = derived_metric_info.as_ref() {
                self.rollback_background_action_queue_counter_transition(
                    tenant, task_group, old_kind, new_kind, metadata,
                );
            }
            return Err(e);
        }
        Ok(JobStatusWrite {
            background_action_transition,
            highest_attempt,
        })
    }

    /// Shared helper: write status value and index entry.
    pub(crate) fn write_job_status_with_index_and_metadata<W: WriteBatcher>(
        writer: &mut W,
        tenant: &str,
        job_id: &str,
        new_status: JobStatus,
        drain_writes: DrainRowWrites,
    ) -> Result<(), JobStoreShardError> {
        Self::write_job_status_with_index_opts_and_metadata(
            writer,
            tenant,
            job_id,
            new_status,
            None,
            drain_writes,
        )
    }

    /// Write the status record, its index entries and its drain row.
    ///
    /// With `drain_writes` set, a non-terminal status is also written to the
    /// job's drain status row, and a terminal one deletes both of the job's
    /// drain rows: drain rows exist for non-terminal jobs only. A status
    /// without the job's enqueue time has no drain row to write.
    pub(crate) fn write_job_status_with_index_opts_and_metadata<W: WriteBatcher>(
        writer: &mut W,
        tenant: &str,
        job_id: &str,
        new_status: JobStatus,
        expire_ts: Option<i64>,
        drain_writes: DrainRowWrites,
    ) -> Result<(), JobStoreShardError> {
        // Write new status value
        let job_status_value = encode_job_status(&new_status);
        let status_key = job_status_key(tenant, job_id);
        match expire_ts {
            Some(ts) => writer.put_with_expire(&status_key, &job_status_value, ts)?,
            None => writer.put(&status_key, &job_status_value)?,
        }
        if drain_writes == DrainRowWrites::Maintain
            && let Some(enqueue_time_ms) = new_status.enqueue_time_ms
        {
            let drain_key = drain_status_key(tenant, enqueue_time_ms, job_id);
            if new_status.is_terminal() {
                writer.delete(&drain_key)?;
                writer.delete(drain_info_key(tenant, enqueue_time_ms, job_id))?;
            } else {
                writer.put(&drain_key, &job_status_value)?;
            }
        }

        // Insert new index entries
        // For Scheduled statuses, use next_attempt_starts_after_ms as the timestamp
        // to enable efficient waiting/future-scheduled range scans.
        let new_kind = new_status.kind;
        let ts = status_index_timestamp(&new_status);
        let timek = idx_status_time_key(tenant, new_kind.as_str(), ts, job_id);
        match expire_ts {
            Some(ets) => writer.put_with_expire(&timek, [], ets)?,
            None => writer.put(&timek, [])?,
        }

        // The status-segmented enqueue-time entry needs the job fields the
        // status record carries; a record without them lists nothing.
        if let Some((enqueue_time_ms, priority)) = new_status.job_fields() {
            let entry_key = idx_status_enqueue_time_key(
                tenant,
                ListingSegment::from_status(&new_status),
                priority,
                enqueue_time_ms,
                job_id,
            );
            let entry_value = StatusEnqueueTimeIndexValue::for_status(&new_status).encode();
            match expire_ts {
                Some(ets) => writer.put_with_expire(&entry_key, &entry_value, ets)?,
                None => writer.put(&entry_key, &entry_value)?,
            }
            if moved_start_listed(&new_status, enqueue_time_ms, now_epoch_ms()) {
                let moved_key = idx_moved_start_key(tenant, priority, enqueue_time_ms, job_id);
                match expire_ts {
                    Some(ets) => writer.put_with_expire(&moved_key, &entry_value, ets)?,
                    None => writer.put(&moved_key, &entry_value)?,
                }
            }
        }

        // Increment tenant status counter for the new status
        writer.merge(
            tenant_status_counter_key(tenant, new_kind.as_str()),
            encode_counter(1),
        )?;

        Ok(())
    }

    /// Retarget a Scheduled job's pending-task timestamp to the concrete DB
    /// task key written by a resumed limit chain.
    ///
    /// Status-based operations such as cancel, reimport, and direct lease
    /// reconstruct the pending task key from `next_attempt_starts_after_ms`.
    /// When a resumed chain deliberately writes at a fresh task-key timestamp
    /// to dodge broker tombstones, this keeps those operations able to find
    /// the task without falling back to a broad task scan.
    ///
    /// `job_enqueue_time_ms` is the job's enqueue time when the chain row
    /// recorded it; with it the status is read from the job's drain row.
    pub(crate) async fn retarget_scheduled_task_key<W: WriteBatcher>(
        &self,
        writer: &mut W,
        tenant: &str,
        job_id: &str,
        attempt_number: u32,
        task_key_start_ms: i64,
        job_enqueue_time_ms: Option<i64>,
    ) -> Result<Option<BackgroundActionMetricTransition>, JobStoreShardError> {
        let old_raw = self
            .get_drain_first(
                writer,
                DrainRow::Status,
                self.concurrency
                    .drain_rows()
                    .status_key(tenant, job_id, job_enqueue_time_ms),
                &job_status_key(tenant, job_id),
            )
            .await?;
        let Some(old_raw) = old_raw else {
            return Ok(None);
        };
        let old = decode_job_status_owned(&old_raw)?;
        if old.kind != JobStatusKind::Scheduled
            || old.current_attempt != Some(attempt_number)
            || old.next_attempt_starts_after_ms == Some(task_key_start_ms)
        {
            return Ok(None);
        }

        let new_status = JobStatus::new(
            JobStatusKind::Scheduled,
            old.changed_at_ms,
            Some(task_key_start_ms),
            old.current_attempt,
        );
        // No JobView is loaded on the retarget path (Scheduled→Scheduled is
        // not a gauge-relevant transition either), so let the helper's
        // fallback handle the rare case where the predicate ever does fire.
        let written = self
            .replace_job_status(
                writer,
                tenant,
                job_id,
                new_status,
                None,
                None,
                job_enqueue_time_ms,
            )
            .await?;
        Ok(written.background_action_transition)
    }
}
