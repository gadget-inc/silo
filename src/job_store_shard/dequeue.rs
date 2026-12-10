//! Task dequeue and processing operations.

use std::collections::HashSet;

use slatedb::WriteBatch;
use slatedb::config::WriteOptions;

use crate::codec::{
    DecodedTask, decode_task, encode_attempt, encode_holder, encode_lease, encode_lease_for_job,
};
use crate::concurrency::ConcurrencyManager;
use crate::drain_rows::drain_row_time;
use crate::dst_events::{self, DstEvent};
use crate::fb::silo::fb;
use crate::job::{JobStatus, JobStatusKind, JobView, Limit};
use crate::job_attempt::{AttemptStatus, JobAttempt, JobAttemptView};
use crate::job_store_shard::counters::BackgroundActionMetricTransition;
use crate::job_store_shard::helpers::{
    DbWriteBatcher, decode_job_status_owned, live_terminal_row_exists, now_epoch_ms,
};
use crate::job_store_shard::holder_release_guard::PendingHolderReleaseGuard;
use crate::job_store_shard::{
    DequeueResult, JobStoreShard, JobStoreShardError, LimitTaskParams, ScheduledRefreshes,
};
use crate::keys::{
    ParsedTaskKey, attempt_key, concurrency_holder_key, leased_task_key, parse_task_key,
};
use crate::shard_range::ShardRange;
use crate::task::{
    DEFAULT_LEASE_MS, HolderRecord, LeaseRecord, LeasedRefreshTask, LeasedTask, Task,
};
use crate::task_broker::{BrokerTask, TaskBrokerRegistry};

/// Mutable accumulators for a single dequeue iteration.
/// Bundles state that each task-type handler needs to read and write,
/// keeping handler signatures clean.
struct DequeueIterationState {
    batch: WriteBatch,
    release_keys: Vec<Vec<u8>>,
    tombstone_keys: Vec<Vec<u8>>,
    grants_to_rollback: Vec<(String, String, String)>,
    background_action_transitions: Vec<BackgroundActionMetricTransition>,
    leased_tasks_for_dst: Vec<(String, String, String)>,
    pending_attempts: Vec<(String, JobView, Vec<u8>)>,
    /// Holders that were deleted in this iteration's batch and need their
    /// in-memory slot released + the grant scanner notified after commit.
    /// Format: (tenant, queue, task_id).
    holder_releases: Vec<(String, String, String)>,
    /// (tenant, queue) pairs whose at-capacity RequestTicket was converted
    /// into a deferred concurrency request in this iteration's batch. The
    /// grant scanner is nudged for each after commit so a slot freed between
    /// `try_reserve` failing and the batch committing is picked up
    /// immediately instead of waiting for the periodic reconcile.
    converted_requests: Vec<(String, String)>,
    /// Task ids whose lease was written into this iteration's batch. The
    /// batch is uncommitted, so a `db.get` cannot see those writes; the
    /// double-dispatch detection guard consults this set to catch a repeat
    /// of the same task id within one dequeue call.
    leased_task_ids: HashSet<String>,
    /// Task ids of every lease row put into this iteration's batch, for the
    /// lease index to confirm once the batch commits.
    leases_written: Vec<String>,
    /// `(tenant, job_id, attempt)` tuples whose chain this iteration has
    /// already continued into the uncommitted batch — including delivering
    /// its RunAttempt. The same-batch half of the duplicate-materialization
    /// guard: a durable read cannot see this batch's terminal-row, lease, or
    /// status writes (and the guard's scan skips rows the batch has deleted),
    /// so a second RequestTicket / CheckRateLimit for the same attempt within
    /// one iteration is caught here.
    materialized_attempts: HashSet<(String, String, u32)>,
    /// Floating queues whose refresh a chain continuation in this
    /// iteration's batch already scheduled.
    scheduled_refreshes: ScheduledRefreshes,
    /// The keys of the task rows this iteration's batch wrote (chain
    /// follow-ups and rate-limit retries). Reported to the broker after
    /// commit so it reads each row when due; the ack path alone only tells
    /// it about deletions.
    followup_task_keys: Vec<Vec<u8>>,
    processed_internal: bool,
}

impl DequeueIterationState {
    fn new(claimed_len: usize) -> Self {
        Self {
            batch: WriteBatch::new(),
            release_keys: Vec::with_capacity(claimed_len),
            tombstone_keys: Vec::with_capacity(claimed_len),
            grants_to_rollback: Vec::new(),
            background_action_transitions: Vec::new(),
            leased_tasks_for_dst: Vec::new(),
            pending_attempts: Vec::new(),
            holder_releases: Vec::new(),
            converted_requests: Vec::new(),
            leased_task_ids: HashSet::new(),
            leases_written: Vec::new(),
            materialized_attempts: HashSet::new(),
            scheduled_refreshes: ScheduledRefreshes::default(),
            followup_task_keys: Vec::new(),
            processed_internal: false,
        }
    }

    fn note_followup_task(&mut self, task_key: Vec<u8>) {
        self.followup_task_keys.push(task_key);
    }

    fn ack_deleted(&mut self, key: &[u8]) {
        self.release_keys.push(key.to_vec());
        self.tombstone_keys.push(key.to_vec());
    }
}

/// RAII guard over a dequeue iteration's `claimed` batch.
///
/// `claim_ready` adds claimed keys to the broker's in-memory `inflight` set,
/// which is only ever drained by `ack_durable` (commit success) or `requeue`
/// (explicit error paths). If the `dequeue` future is dropped mid-iteration
/// (LeaseTasks RPC cancelled / deadline / disconnect) or panics, neither runs
/// and the whole batch is stranded in `inflight` forever (no TTL), which is the
/// root cause of `silo_broker_inflight_size` growing and never draining.
///
/// This guard closes that gap: every normal exit `disarm`s it (handing the
/// tasks back to the existing `ack_durable`/`requeue` logic), so its `Drop`
/// fires *only* on cancellation/panic, where it releases the claimed keys from
/// `inflight`. It deliberately uses `release_inflight` (release-only) rather
/// than `requeue` (re-buffer) so an ambiguous commit can't cause double
/// dispatch — see [`TaskBrokerRegistry::release_inflight`].
///
/// Relies on unwinding `Drop` for the panic case (the crate uses the default
/// `panic = "unwind"`); future cancellation runs `Drop` regardless.
struct ClaimedInflightGuard<'a> {
    brokers: &'a TaskBrokerRegistry,
    tasks: Option<Vec<BrokerTask>>,
}

impl<'a> ClaimedInflightGuard<'a> {
    fn new(brokers: &'a TaskBrokerRegistry, tasks: Vec<BrokerTask>) -> Self {
        Self {
            brokers,
            tasks: Some(tasks),
        }
    }

    /// The claimed tasks still under guard.
    fn tasks(&self) -> &[BrokerTask] {
        self.tasks.as_deref().unwrap_or(&[])
    }

    /// Take ownership of the claimed batch back, neutralizing the guard so its
    /// `Drop` is a no-op. Called on every normal exit path.
    fn disarm(&mut self) -> Vec<BrokerTask> {
        self.tasks.take().unwrap_or_default()
    }
}

impl Drop for ClaimedInflightGuard<'_> {
    fn drop(&mut self) {
        if let Some(tasks) = self.tasks.take() {
            if tasks.is_empty() {
                return;
            }
            let keys: Vec<Vec<u8>> = tasks.iter().map(|t| t.key.clone()).collect();
            tracing::warn!(
                count = keys.len(),
                "dequeue future dropped/panicked after claim; releasing in-flight tasks"
            );
            self.brokers.release_inflight(&keys);
        }
    }
}

/// RAII guard over the in-memory concurrency reservations made by
/// `try_reserve` during a dequeue iteration but not yet confirmed durable.
///
/// **Why this exists.** `try_reserve` bumps `ConcurrencyCounts.holders` *before*
/// the batch commits, so admission decisions see the reservation immediately
/// (see `concurrency.rs` TOCTOU note). Three exit paths handle this today:
/// handler-error-before-commit and commit-failure both call `rollback_grant`;
/// commit-success leaves the reservation in place (now backed by the durable
/// holder row written by the same batch). A fourth exit — the dequeue future
/// being cancelled around the `write_with_options(...await_durable).await`
/// — was unhandled, so on cancellation the in-memory reservation stayed but
/// nothing in the rollback paths ran, leaking a phantom holder.
///
/// **What it does.** Holds the `(tenant, queue, task_id)` tuples awaiting
/// commit confirmation. On every normal exit (handler-error / commit-failure
/// / commit-success), the dequeue body calls `disarm()` or `take_all()` to handle
/// the contents itself. If the future is instead dropped or panics, the Drop
/// fires with whatever is still in `pending` and enqueues each tuple onto
/// `ConcurrencyManager`'s reconciliation queue. The periodic reconciler then
/// resolves the ambiguous "did the WAL apply?" by point-lookup against the
/// durable holder row — see `ConcurrencyManager::reconcile_pending_holders`.
///
/// Sibling to [`ClaimedInflightGuard`]; same `Option<Vec<…>>` armed/disarmed
/// pattern.
struct PendingGrantGuard<'a> {
    concurrency: &'a ConcurrencyManager,
    pending: Option<Vec<(String, String, String)>>,
}

impl<'a> PendingGrantGuard<'a> {
    fn new(concurrency: &'a ConcurrencyManager) -> Self {
        Self {
            concurrency,
            pending: Some(Vec::new()),
        }
    }

    fn extend<I: IntoIterator<Item = (String, String, String)>>(&mut self, iter: I) {
        if let Some(v) = self.pending.as_mut() {
            v.extend(iter);
        }
    }

    /// Drain the buffer without disarming. Used after commit-success — the
    /// reservations are now backed by durable rows and the caller confirms
    /// each one — and the guard stays armed for the next iteration.
    fn take_all(&mut self) -> Vec<(String, String, String)> {
        self.pending
            .as_mut()
            .map(std::mem::take)
            .unwrap_or_default()
    }

    /// Take ownership of the pending tuples back, neutralizing the guard so
    /// its Drop is a no-op. Used at terminal exit paths (commit-failure +
    /// dequeue Ok return); callers that disarm on commit-failure run
    /// `rollback_grant` over the returned vec themselves.
    fn disarm(&mut self) -> Vec<(String, String, String)> {
        self.pending.take().unwrap_or_default()
    }
}

impl Drop for PendingGrantGuard<'_> {
    fn drop(&mut self) {
        let Some(pending) = self.pending.take() else {
            return;
        };
        if pending.is_empty() {
            return;
        }
        tracing::warn!(
            count = pending.len(),
            "dequeue future dropped/panicked with pending concurrency grants; queueing reconciliation"
        );
        for (tenant, queue, task_id) in pending {
            self.concurrency
                .request_reconciliation(tenant, queue, task_id);
        }
    }
}

impl JobStoreShard {
    /// Dequeue up to `max_tasks` tasks available now, ordered by time then priority.
    ///
    /// This method processes internal tasks (CheckRateLimit, RequestTicket) transparently and returns
    /// RunAttempt tasks for job execution and RefreshFloatingLimit tasks for workers to refresh floating limits.
    ///
    /// The `task_group` parameter specifies which task group to poll for tasks.
    ///
    /// Pending refreshes are drained from the group's refresh index before
    /// any job work is claimed from the broker, so a refresh is handed over
    /// regardless of the group's job backlog, even when `max_tasks` is zero
    /// or the broker buffer is empty. Refresh rows still in the task line
    /// are leased when the broker reaches them.
    pub async fn dequeue(
        &self,
        worker_id: &str,
        task_group: &str,
        max_tasks: usize,
    ) -> Result<DequeueResult, JobStoreShardError> {
        let mut refresh_out: Vec<LeasedRefreshTask> =
            self.drain_pending_refreshes(worker_id, task_group).await?;
        if max_tasks == 0 {
            return Ok(DequeueResult {
                tasks: Vec::new(),
                refresh_tasks: refresh_out,
            });
        }

        let mut out: Vec<LeasedTask> = Vec::new();
        // Tuple: (tenant, job_view, encoded_attempt_bytes)
        // We keep the encoded bytes to construct JobAttemptView without a DB readback.
        let mut pending_attempts: Vec<(String, JobView, Vec<u8>)> = Vec::with_capacity(max_tasks);

        // Track grants made during this dequeue for rollback on failure
        // *and* for reconciliation on dequeue-future cancellation. Format:
        // (tenant, queue, task_id). See `PendingGrantGuard` for the
        // cancellation-safety rationale.
        let mut grant_guard = PendingGrantGuard::new(&self.concurrency);
        // Track leased tasks for DST event emission after commit
        // Format: (tenant, job_id, task_id)
        let mut leased_tasks_for_dst: Vec<(String, String, String)> = Vec::new();
        // Track holders deleted in the batch that need post-commit in-memory
        // release + grant-scanner wakeup *and* reconciliation on
        // cancellation. Format: (tenant, queue, task_id). See
        // `PendingHolderReleaseGuard` for the cancellation-safety rationale.
        let mut holder_guard = PendingHolderReleaseGuard::new(&self.concurrency);

        // Loop to process internal tasks until we have tasks that are destined for the worker, or no more ready tasks at all.
        const MAX_INTERNAL_ITERATIONS: usize = 10;
        for _iteration in 0..MAX_INTERNAL_ITERATIONS {
            let remaining = max_tasks.saturating_sub(out.len() + pending_attempts.len());
            if remaining == 0 {
                break;
            }

            // [SILO-DEQ-1] Claim from the broker buffer for the specified task_group
            let claimed: Vec<BrokerTask> = self
                .brokers
                .claim_ready_or_nudge(task_group, remaining)
                .await;

            if claimed.is_empty() {
                break;
            }

            let now_ms = now_epoch_ms();
            let expiry_ms = now_ms + DEFAULT_LEASE_MS;
            let mut state = DequeueIterationState::new(claimed.len());

            // Guard the claimed batch: if this dequeue future is cancelled or
            // panics before a normal disarm below, its Drop releases these keys
            // from the broker's in-flight set instead of leaking them there.
            let mut inflight_guard = ClaimedInflightGuard::new(&self.brokers, claimed);

            // Get the shard range for split-aware filtering
            let shard_range = self.get_range();

            let mut handler_err: Option<JobStoreShardError> = None;
            for entry in inflight_guard.tasks() {
                let decoded = &entry.decoded;

                // Check if task's tenant is within shard range
                // Tasks for tenants outside the range are defunct (from before a split)
                let task_tenant = decoded.tenant();

                if !shard_range.contains_tenant(task_tenant) {
                    // Task is for a tenant outside our range - delete and skip
                    state.batch.delete(&entry.key);
                    state.ack_deleted(&entry.key);
                    tracing::debug!(
                        tenant = %task_tenant,
                        range = %shard_range,
                        "dequeue: skipping defunct task (tenant outside shard range)"
                    );
                    continue;
                }

                let handler_result: Result<(), JobStoreShardError> = match decoded.variant_type() {
                    fb::TaskVariant::RequestTicket => {
                        self.handle_request_ticket(
                            &mut state,
                            &entry.key,
                            decoded,
                            &shard_range,
                            worker_id,
                            now_ms,
                            expiry_ms,
                        )
                        .await
                    }
                    fb::TaskVariant::CheckRateLimit => {
                        self.handle_check_rate_limit(&mut state, &entry.key, decoded, now_ms)
                            .await
                    }
                    fb::TaskVariant::RefreshFloatingLimit => self.handle_refresh_floating_limit(
                        &mut state,
                        &mut refresh_out,
                        &entry.key,
                        decoded,
                        worker_id,
                        expiry_ms,
                    ),
                    fb::TaskVariant::RunAttempt => {
                        self.handle_run_attempt(
                            &mut state, &entry.key, decoded, worker_id, now_ms, expiry_ms,
                        )
                        .await
                    }
                    other => Err(JobStoreShardError::Codec(format!(
                        "unexpected task variant {:?}",
                        other
                    ))),
                };

                if let Err(e) = handler_result {
                    // Handler bailed mid-iteration. The batch will not be
                    // committed, but any in-memory `try_reserve` reservations
                    // that handlers (or the chain walker beneath them) pushed
                    // into `state.grants_to_rollback` are real — release them
                    // here or they leak as phantom holders. The outer
                    // `grants_to_rollback` accumulator is always empty at this
                    // point (cleared at the end of the prior iteration, not
                    // yet merged for this one), so draining `state` is
                    // sufficient. `holder_releases` is paired with batched
                    // deletes that will not happen, so it must NOT be drained.
                    for (tenant, queue, task_id) in state.grants_to_rollback.drain(..) {
                        self.concurrency.rollback_grant(&tenant, &queue, &task_id);
                    }
                    // Break so the `inflight_guard` borrow ends before we
                    // disarm + requeue below.
                    handler_err = Some(e);
                    break;
                }
            }
            if let Some(e) = handler_err {
                for transition in &state.background_action_transitions {
                    self.rollback_background_action_metric_gauge_transition(transition);
                }
                // Known not-committed state: re-buffer for immediate re-pickup.
                self.brokers.requeue(inflight_guard.disarm());
                return Err(e);
            }

            // Merge iteration state into the cancellation-safe guards. Pushes
            // moved here from the iteration-local `state.*` only after every
            // handler in this iteration succeeded — the handler-error path
            // above already drained `state.grants_to_rollback` synchronously
            // and discarded `state.holder_releases` (paired with a batch that
            // will not commit), matching today's semantics.
            grant_guard.extend(state.grants_to_rollback.drain(..));
            holder_guard.extend(state.holder_releases.drain(..));

            // Two-phase DST events: emit before write for correct causal ordering,
            // confirm after write succeeds, cancel if write fails.
            let write_op = dst_events::next_write_op();
            for (tenant, job_id, task_id) in leased_tasks_for_dst
                .drain(..)
                .chain(state.leased_tasks_for_dst.drain(..))
            {
                dst_events::emit_pending(
                    DstEvent::TaskLeased {
                        tenant: tenant.clone(),
                        job_id: job_id.clone(),
                        task_id,
                        worker_id: worker_id.to_string(),
                    },
                    write_op,
                );
                dst_events::emit_pending(
                    DstEvent::JobStatusChanged {
                        tenant,
                        job_id,
                        new_status: "Running".to_string(),
                    },
                    write_op,
                );
            }

            // Commit durable state — write_with_options with await_durable:true blocks
            // until the WAL is flushed to object storage, so no separate flush is needed.
            // A follow-up task row becomes visible to broker scans before
            // that; tell the broker first so such a scan buffers it.
            self.brokers.expect_tasks_written(&state.followup_task_keys);
            if !state.batch.is_empty()
                && let Err(e) = self
                    .db
                    .write_with_options(
                        state.batch,
                        &WriteOptions {
                            await_durable: true,
                            ..Default::default()
                        },
                    )
                    .await
            {
                dst_events::cancel_write(write_op);
                // Commit failed: known not-durable. Roll back all grants and
                // discard pending holder releases (paired durable deletes
                // didn't land, so the durable rows still exist and the
                // in-memory state is already correct). Disarming both guards
                // here means their Drop is a no-op on the `return Err` below.
                for (tenant, queue, task_id) in grant_guard.disarm() {
                    self.concurrency.rollback_grant(&tenant, &queue, &task_id);
                }
                for transition in &state.background_action_transitions {
                    self.rollback_background_action_metric_gauge_transition(transition);
                }
                let _ = holder_guard.disarm();
                // Put back all claimed entries since we didn't lease them durably
                self.brokers.requeue(inflight_guard.disarm());
                return Err(JobStoreShardError::from(e));
            }
            dst_events::confirm_write(write_op);
            for task_id in &state.leases_written {
                self.leases.confirm_written(task_id, expiry_ms);
            }
            self.mark_refresh_pending_groups(state.scheduled_refreshes.task_groups());
            self.request_grants_for_yielded_queues(&state.scheduled_refreshes);

            // DB write succeeded — grants are now backed by durable holder
            // rows, no rollback needed. Confirm each one in memory and empty
            // the guard's buffer (keeps it armed for the next iteration); the
            // next iteration's pushes start from empty.
            for (tenant, queue, task_id) in grant_guard.take_all() {
                self.concurrency.confirm_grant(&tenant, &queue, &task_id);
            }

            // Post-commit: drop in-memory slots for any holders we removed in
            // this batch (e.g. a RunAttempt task we dropped because its job_info
            // was missing) and wake the grant scanner so a queued requester
            // can take the freed slot. `take_all` empties the guard but keeps
            // it armed for the next iteration.
            for (tenant, queue, task_id) in holder_guard.take_all() {
                self.concurrency
                    .counts()
                    .atomic_release(&tenant, &queue, &task_id);
                self.concurrency.request_grant(&tenant, &queue);
            }

            // Post-commit: nudge the grant scanner for every queue whose
            // parked ticket we just converted into a deferred request.
            // Closes the race where the gating slot
            // freed between try_reserve failing and this batch committing;
            // without the nudge the request waits for the periodic reconcile.
            // No cancellation guard is needed (unlike holder_releases): a
            // missed nudge self-heals via that same reconcile, and a spurious
            // nudge is harmless (process_grants re-checks capacity). The
            // metric is recorded here rather than in the handler so it only
            // counts durable conversions.
            let converted = state.converted_requests.len() as u64;
            for (tenant, queue) in state.converted_requests.drain(..) {
                self.concurrency.request_grant(&tenant, &queue);
            }
            if let Some(ref m) = self.metrics {
                m.record_concurrency_tickets_converted(self.name(), converted);
            }

            // Collect pending attempts from this iteration
            pending_attempts.append(&mut state.pending_attempts);

            // [SILO-DEQ-3] Ack durable and evict from buffer.
            // TaskBroker tracks all release keys for inflight cleanup, but only
            // installs tombstones for keys that were durably deleted.
            self.brokers
                .ack_durable(task_group, &state.release_keys, &state.tombstone_keys);
            self.brokers.evict_keys(&state.release_keys);
            // Commit succeeded: `ack_durable` already released these keys from
            // in-flight, so neutralize the guard to avoid a redundant release.
            let _ = inflight_guard.disarm();
            tracing::debug!(
                release_keys = state.release_keys.len(),
                tombstone_keys = state.tombstone_keys.len(),
                pending_attempts = pending_attempts.len(),
                buffer_size = self.brokers.group_buffer_len(task_group),
                inflight = self.brokers.group_inflight_len(task_group),
                processed_internal = state.processed_internal,
                "dequeue: acked and evicted keys"
            );

            // Tell the broker about the task rows this batch wrote, so the
            // next iteration's nudge (or a later poll) reads them: a row
            // due now wakes the scanner, a future-dated one lowers the
            // broker's recorded next-ready time.
            self.brokers.notify_tasks_written(&state.followup_task_keys);

            // If we only processed internal tasks and haven't filled max_tasks, loop again
            // to pick up the follow-up tasks we just inserted into the broker
            if !state.processed_internal {
                // We processed real RunAttempt tasks, no need to loop
                break;
            }
            // Continue looping to process any follow-up tasks
        }

        // Build LeasedTask results from pending_attempts using pre-encoded bytes
        for (tenant, job_view, attempt_bytes) in pending_attempts.into_iter() {
            let attempt_view = JobAttemptView::new(attempt_bytes)?;
            out.push(LeasedTask::new(tenant, job_view, attempt_view));
        }
        tracing::debug!(
            worker_id = %worker_id,
            returned = out.len(),
            refresh_tasks = refresh_out.len(),
            "dequeue: completed"
        );
        Ok(DequeueResult {
            tasks: out,
            refresh_tasks: refresh_out,
        })
    }

    /// Write a lease record, set job status to Running, and create an attempt record.
    /// Returns the encoded attempt bytes for constructing `pending_attempts`.
    #[allow(clippy::too_many_arguments)]
    async fn write_lease_and_attempt(
        &self,
        batch: &mut WriteBatch,
        worker_id: &str,
        task: &Task,
        task_id: &str,
        tenant: &str,
        job_id: &str,
        attempt_number: u32,
        relative_attempt_number: u32,
        now_ms: i64,
        expiry_ms: i64,
        job_metric_info: Option<&JobView>,
    ) -> Result<(Vec<u8>, Option<BackgroundActionMetricTransition>), JobStoreShardError> {
        // [SILO-DEQ-4] Create lease record
        let lease_key = leased_task_key(task_id);
        let record = LeaseRecord {
            worker_id: worker_id.to_string(),
            task: task.clone(),
            expiry_ms,
            started_at_ms: now_ms,
        };
        // The lease records the job's enqueue time so the attempt's
        // completion can read the job's drain rows.
        let leased_value =
            encode_lease_for_job(&record, job_metric_info.map(JobView::enqueue_time_ms));
        self.leases.expect_written(task_id, expiry_ms);
        batch.put(&lease_key, &leased_value);

        // [SILO-DEQ-6] Mark job as running
        let job_status = JobStatus::running(now_ms).with_latest_attempt(attempt_number);
        let background_action_transition = self
            .set_job_status_with_index(
                &mut DbWriteBatcher::new(&self.db, batch),
                tenant,
                job_id,
                job_status,
                job_metric_info,
            )
            .await?;

        // [SILO-DEQ-5] Create attempt record
        let attempt = JobAttempt {
            job_id: job_id.to_string(),
            attempt_number,
            relative_attempt_number,
            task_id: task_id.to_string(),
            started_at_ms: now_ms,
            status: AttemptStatus::Running,
        };
        let attempt_val = encode_attempt(&attempt);
        let akey = attempt_key(tenant, job_id, attempt_number);
        batch.put(&akey, &attempt_val);

        Ok((attempt_val, background_action_transition))
    }

    /// Whether `attempt_key`'s chain already has a live terminal
    /// materialization, making any further grant source for it a duplicate:
    /// the job is `Running` at that attempt (materialized AND dispatched),
    /// this iteration's batch already continued the chain
    /// (`materialized_attempts` — invisible to a durable read), or a live
    /// `RunAttempt` / `CheckRateLimit` row exists at the parent's start time
    /// or the status-pointed start (`live_terminal_row_exists`, ignoring
    /// every row this iteration's batch has already deleted —
    /// `tombstone_keys` — since those deletes are uncommitted and a durable
    /// read still sees them). Skipping all batch-deleted rows, not just the
    /// caller's own, keeps same-start peers claimed into one batch from
    /// mutually deferring: the last peer scanned sees only tombstoned
    /// evidence and continues the chain.
    async fn attempt_already_materialized(
        &self,
        state: &DequeueIterationState,
        status: &JobStatus,
        attempt_key: &(String, String, u32),
        task_group: &str,
        priority: u8,
        parent_start_time_ms: i64,
    ) -> Result<bool, JobStoreShardError> {
        if status.kind == JobStatusKind::Running
            || state.materialized_attempts.contains(attempt_key)
        {
            return Ok(true);
        }
        let mut starts = vec![parent_start_time_ms];
        if let Some(s) = status.next_attempt_starts_after_ms {
            starts.push(s);
        }
        let (_, job_id, attempt_number) = attempt_key;
        Ok(live_terminal_row_exists(
            &self.db,
            task_group,
            priority,
            job_id,
            *attempt_number,
            &starts,
            &state.tombstone_keys,
        )
        .await?)
    }

    /// Process a RequestTicket task.
    ///
    /// The ticket carries the chain's task_id, the persisted limits list,
    /// limit_index, and held_queues. Behavior:
    ///
    /// 1. Sanity-check that the job still exists (cheap status check; no
    ///    JobInfo fetch — the limits we need ride on the ticket itself).
    /// 2. Resolve the gating queue's capacity from the persisted limits.
    /// 3. `try_reserve` the slot. If at capacity, delete the ticket and
    ///    convert it into a deferred concurrency request record (drained by
    ///    the grant scanner; nudged post-commit) — leaving at-capacity
    ///    tickets in place head-of-line-blocks the broker scan.
    /// 4. On grant: write the holder, delete the ticket, and call
    ///    `enqueue_limit_task_at_index` with `limit_index + 1` to write the
    ///    follow-up task. Use `now_ms` for the follow-up's task_key — the
    ///    broker tombstones the just-deleted task_key, so a chain that
    ///    re-emits at the same key would be silently suppressed (see the
    ///    project_broker_tombstone_chain_continuation memory).
    /// 5. This iteration produces no leasable task. The follow-up (RunAttempt
    ///    or CheckRateLimit or a new deferred request) is at a fresh task_key
    ///    and will be picked up by the next broker scan.
    #[allow(clippy::too_many_arguments)]
    async fn handle_request_ticket(
        &self,
        state: &mut DequeueIterationState,
        task_key: &[u8],
        decoded: &DecodedTask,
        _shard_range: &ShardRange,
        _worker_id: &str,
        now_ms: i64,
        _expiry_ms: i64,
    ) -> Result<(), JobStoreShardError> {
        let rt = decoded.as_request_ticket().ok_or_else(|| {
            JobStoreShardError::Codec("expected RequestTicket variant".to_string())
        })?;
        let queue = rt.queue().unwrap_or_default().to_string();
        let tenant = rt.tenant().unwrap_or_default().to_string();
        let job_id = rt.job_id().unwrap_or_default().to_string();
        let attempt_number = rt.attempt_number();
        let relative_attempt_number = rt.relative_attempt_number();
        let task_id = rt.task_id().unwrap_or_default().to_string();
        let req_task_group = rt.task_group().unwrap_or_default().to_string();
        let limit_index = rt.limit_index();
        let stored_held_queues: Vec<String> = rt
            .held_queues()
            .map(|v| v.iter().map(|s| s.to_string()).collect())
            .unwrap_or_default();
        let limits: Vec<Limit> = crate::codec::limit_entries_to_owned(rt.limits());
        state.processed_internal = true;

        // Cancellation is not checked here — cancel_job eagerly removes tasks;
        // any stale task that survives will be discovered as cancelled by the
        // worker via heartbeat.

        // Existence check: a missing job_status means the job has been wiped,
        // so the ticket is orphan. Just delete it. Cheaper than a JobInfo
        // fetch.
        //
        // If the ticket is dropped (terminal/missing/unreadable status), any
        // concurrency holders the chain already accumulated (carried in
        // `stored_held_queues`) must be released — otherwise those slots are
        // permanently leaked. Mirrors the missing-job_info branches in
        // handle_check_rate_limit and handle_run_attempt.
        let drop_ticket_and_release = |state: &mut DequeueIterationState| {
            state.batch.delete(task_key);
            state.ack_deleted(task_key);
            for q in stored_held_queues.iter() {
                state
                    .batch
                    .delete(concurrency_holder_key(&tenant, q, &task_id));
                state
                    .holder_releases
                    .push((tenant.clone(), q.clone(), task_id.clone()));
            }
        };
        let recorded_enqueue_time_ms = decoded.job_enqueue_time_ms();
        let status_raw = self
            .read_chain_status(
                &tenant,
                &job_id,
                drain_row_time(recorded_enqueue_time_ms, attempt_number, rt.start_time_ms()),
                |status| !status.is_terminal() && status.current_attempt == Some(attempt_number),
            )
            .await?;
        let status = match status_raw {
            Some(raw) => match decode_job_status_owned(&raw) {
                Ok(status)
                    if matches!(
                        status.kind,
                        JobStatusKind::Succeeded | JobStatusKind::Failed | JobStatusKind::Cancelled
                    ) =>
                {
                    // Terminal: drop the ticket and release upstream holders.
                    drop_ticket_and_release(state);
                    return Ok(());
                }
                Ok(status) => status,
                Err(_) => {
                    // Unreadable status — treat as missing.
                    drop_ticket_and_release(state);
                    return Ok(());
                }
            },
            None => {
                drop_ticket_and_release(state);
                return Ok(());
            }
        };

        // The status record knows the job's enqueue time even when the
        // ticket does not, so the rows written below record it.
        let job_enqueue_time_ms = status.enqueue_time_ms.or(recorded_enqueue_time_ms);

        // A ticket is only current for the attempt the job status schedules.
        // A ticket for another attempt is a remnant of an earlier chain (its
        // attempt could only advance after that chain materialized and
        // dispatched), so drop it and release its holders.
        if status.current_attempt != Some(attempt_number) {
            drop_ticket_and_release(state);
            return Ok(());
        }

        // Duplicate-materialization guard: this ticket is a second grant
        // source for a chain that already materialized. Drop it WITHOUT
        // releasing holders, which the live chain owns under the same task id.
        let parent = parse_task_key(task_key);
        let parent_start_time_ms = parent
            .as_ref()
            .map(|p| p.start_time_ms as i64)
            .unwrap_or(now_ms);
        let parent_epoch_ms = parent.as_ref().map(|p| p.epoch_ms as i64).unwrap_or(0);
        let attempt_key = (tenant.clone(), job_id.clone(), attempt_number);
        if self
            .attempt_already_materialized(
                state,
                &status,
                &attempt_key,
                &req_task_group,
                rt.priority(),
                parent_start_time_ms,
            )
            .await?
        {
            tracing::warn!(
                tenant = %tenant,
                job_id = %job_id,
                task_id = %task_id,
                attempt = attempt_number,
                "dropping duplicate RequestTicket; the attempt's chain already has a live terminal row or is running"
            );
            state.batch.delete(task_key);
            state.ack_deleted(task_key);
            return Ok(());
        }

        // Capacity comes from the persisted limits (no JobInfo round-trip).
        let (max_allowed, limit_type) = crate::concurrency::ConcurrencyManager::capacity_for_queue(
            &self.db, &tenant, &queue, &limits,
        )
        .await;
        self.concurrency
            .cache_queue_limit(&tenant, &queue, max_allowed as u32, limit_type);

        // A due ticket leaves a free slot to the jobs already waiting on the
        // queue, like an arriving enqueue. Tickets converted earlier in this
        // iteration are waiters the durable counter does not show yet.
        let yields_to_waiters = state
            .converted_requests
            .iter()
            .any(|(t, q)| t == &tenant && q == &queue)
            || self
                .concurrency
                .arrival_yields_to_waiters(
                    &self.db,
                    &self.get_range(),
                    &tenant,
                    &queue,
                    max_allowed,
                )
                .await?;

        // Atomically reserve a slot (preserves the original TOCTOU invariant).
        let reserved = !yields_to_waiters
            && self
                .concurrency
                .counts()
                .try_reserve(
                    &self.db,
                    &self.get_range(),
                    &tenant,
                    &queue,
                    &task_id,
                    max_allowed,
                    &job_id,
                )
                .await?;

        if !reserved {
            // Out of capacity, or yielding to waiters. Do NOT leave the ticket in
            // the task keyspace — the broker rescans the group from the front
            // every pass and claims in key order, so a pile of permanently
            // unconsumable tickets head-of-line blocks every later-keyed task
            // in the group (tests/broker_head_of_line_blocking_tests.rs).
            // Convert it into a deferred concurrency request record instead:
            // the same durable shape an at-capacity immediate enqueue writes
            // ([SILO-ENQ-CONC-6]), drained by the grant scanner when a slot
            // frees.
            //
            // The request keeps the ticket's ORIGINAL start_time_ms and
            // priority: cancel/reimport locate request records by the narrow
            // (tenant, queue, start_time, priority, job_id, attempt) prefix
            // derived from job status, and process_grants grants in key
            // order, so the job keeps its queue position.
            //
            // No rollback handling is needed: nothing was reserved in memory
            // (try_reserve failed), and if the batch never commits the ticket
            // survives durably and is re-converted on the next claim.
            state.batch.delete(task_key);
            state.ack_deleted(task_key);
            let mut writer = DbWriteBatcher::new(&self.db, &mut state.batch);
            let request_write = self.concurrency.append_request_edits(
                &mut writer,
                &tenant,
                &queue,
                rt.start_time_ms(),
                rt.priority(),
                &job_id,
                attempt_number,
                relative_attempt_number,
                &req_task_group,
                limit_index,
                &stored_held_queues,
                &task_id,
                &limits,
                job_enqueue_time_ms,
            )?;
            state.scheduled_refreshes.track_request_write(request_write);
            // The ticket just became a waiter on this queue. Its request row
            // sits in the uncommitted batch, invisible to the durable waiter
            // probe, so the ticket supplies the waiter signal directly (as
            // the enqueue path does for a job that just requested a ticket).
            // A task under an empty group lands where no broker scans.
            let floating = limits.iter().find_map(|limit| match limit {
                Limit::FloatingConcurrency(fl) if fl.key == queue => Some(fl),
                _ => None,
            });
            // An earlier ticket on this queue in the same iteration already ran
            // this decision against the same durable row and `now_ms`.
            let already_converted = state
                .converted_requests
                .iter()
                .any(|(t, q)| t == &tenant && q == &queue);
            // The refresh is optional: an unreadable state row must not fail
            // the conversion, or the same head ticket would be retried on
            // every claim and stall the task group.
            if let Some(fl) = floating
                && !req_task_group.is_empty()
                && !already_converted
                && let Err(e) = self
                    .schedule_floating_refresh_for_ticket(
                        &mut writer,
                        &mut state.scheduled_refreshes,
                        &tenant,
                        fl,
                        now_ms,
                        &req_task_group,
                    )
                    .await
            {
                tracing::warn!(
                    tenant = %tenant,
                    queue = %queue,
                    error = %e,
                    "converted ticket to a waiter but could not schedule a floating limit refresh"
                );
            }
            state
                .converted_requests
                .push((tenant.clone(), queue.clone()));
            return Ok(());
        }

        // Track this grant so a batch failure rolls back the reservation.
        state
            .grants_to_rollback
            .push((tenant.clone(), queue.clone(), task_id.clone()));

        // Write the holder for the just-won queue.
        let holder_val = encode_holder(&HolderRecord {
            granted_at_ms: now_ms,
            job_id: Some(job_id.clone()),
            attempt_number: Some(attempt_number),
        });
        state.batch.put(
            concurrency_holder_key(&tenant, &queue, &task_id),
            &holder_val,
        );

        // Delete the original ticket and continue the chain. The follow-up
        // task is written at a fresh task_key (start_at_ms=now_ms) so the
        // broker tombstone for `task_key` doesn't suppress its re-pickup.
        state.batch.delete(task_key);
        state.ack_deleted(task_key);

        let mut new_held = stored_held_queues;
        new_held.push(queue.clone());

        // The continuation keeps the ticket's original `start_time_ms` as its
        // broker-ordering start time. A just-granted ticket has already waited;
        // re-stamping it at `now_ms` would shove the holder-bearing follow-up to
        // the back of the broker's start-time-ordered scan, where a capped scan
        // may never reach it — the granted-RunAttempt back-of-queue leak
        // (the production back-of-queue wedge incident). The tombstone dodge
        // for the just-deleted ticket's task_key moves to the trailing
        // `epoch_ms`: all other key components
        // (task_group, priority, job_id, attempt_number) are constant within a
        // chain, so a fresh `epoch_ms` strictly past the parent's makes the
        // follow-up key unique even when it reuses the parent's start_time.
        let task_key_epoch_ms = now_ms.max(parent_epoch_ms + 1);

        let mut writer = DbWriteBatcher::new(&self.db, &mut state.batch);
        let chain_result = self
            .enqueue_limit_task_at_index(
                &mut writer,
                LimitTaskParams {
                    tenant: &tenant,
                    task_id: &task_id,
                    job_id: &job_id,
                    attempt_number,
                    relative_attempt_number,
                    limit_index: (limit_index + 1) as usize,
                    limits: &limits,
                    priority: rt.priority(),
                    // Keep the original scheduled start (the ticket's key start);
                    // dodge the just-deleted ticket's tombstone via epoch.
                    scheduled_at_ms: parent_start_time_ms,
                    task_key_epoch_ms,
                    now_ms,
                    job_enqueue_time_ms,
                    held_queues: new_held,
                    task_group: &req_task_group,
                    skip_try_reserve: false,
                    scheduled_refreshes: &mut state.scheduled_refreshes,
                },
            )
            .await?;

        state.materialized_attempts.insert(attempt_key);

        // Each (queue, task_id) the chain reserved also needs rollback if the
        // batch write fails.
        for (q, tid) in chain_result.grants {
            state.grants_to_rollback.push((tenant.clone(), q, tid));
        }
        if let Some(written) = &chain_result.written_task
            && let Some(transition) = self
                .retarget_scheduled_task_key(
                    &mut writer,
                    &tenant,
                    &job_id,
                    attempt_number,
                    written.start_time_ms,
                    job_enqueue_time_ms,
                )
                .await?
        {
            state.background_action_transitions.push(transition);
        }
        if let Some(written) = chain_result.written_task {
            state.note_followup_task(written.key);
        }

        // Metrics: account the grant as a Scanned-path ticket.
        if let Some(ref m) = self.metrics {
            m.record_concurrency_tickets_granted(
                self.name(),
                crate::metrics::GrantPath::Scanned,
                1,
            );
            if let Some(parsed) = parse_task_key(task_key) {
                let latency_ms = (now_ms - parsed.start_time_ms as i64).max(0) as f64;
                m.record_ready_to_start_latency_ms(self.name(), &req_task_group, latency_ms);
            }
        }

        Ok(())
    }

    /// Process a CheckRateLimit task: check rate limit, enqueue follow-up or retry.
    async fn handle_check_rate_limit(
        &self,
        state: &mut DequeueIterationState,
        task_key: &[u8],
        decoded: &DecodedTask,
        now_ms: i64,
    ) -> Result<(), JobStoreShardError> {
        // Materialize the full task since we need most fields for the Gubernator call
        let Task::CheckRateLimit {
            task_id: ref check_task_id,
            ref tenant,
            ref job_id,
            attempt_number,
            relative_attempt_number: check_relative_attempt_number,
            limit_index,
            ref rate_limit,
            retry_count,
            started_at_ms,
            priority,
            ref held_queues,
            task_group: ref check_task_group,
        } = decoded.to_task()?
        else {
            return Err(JobStoreShardError::Codec(
                "expected CheckRateLimit variant".to_string(),
            ));
        };

        state.processed_internal = true;
        state.batch.delete(task_key);
        state.ack_deleted(task_key);

        // Parent task_key's start_time_ms / epoch_ms. Both the success and retry
        // branches keep the parent's start_time (so the follow-up keeps its
        // broker-ordering position) and dodge the tombstone we just installed via
        // a fresh `epoch_ms` strictly past the parent's.
        let parent = parse_task_key(task_key);
        let parent_start_time_ms = parent
            .as_ref()
            .map(|p| p.start_time_ms as i64)
            .unwrap_or(now_ms);
        let parent_epoch_ms = parent.as_ref().map(|p| p.epoch_ms as i64).unwrap_or(0);

        // Terminal-status short-circuit. Symmetric with handle_request_ticket:
        // if the job is Succeeded/Failed/Cancelled there's no point calling
        // Gubernator (wastes quota) or advancing the chain (leaks slots until
        // a worker happens to discover cancellation on heartbeat). Drop the
        // task and release any upstream holders the chain accumulated.
        let drop_and_release = |state: &mut DequeueIterationState| {
            for q in held_queues.iter() {
                let queue = q.clone();
                state
                    .batch
                    .delete(concurrency_holder_key(tenant, &queue, check_task_id));
                state
                    .holder_releases
                    .push((tenant.to_string(), queue, check_task_id.to_string()));
            }
        };
        let recorded_enqueue_time_ms = decoded.job_enqueue_time_ms();
        let status_raw = self
            .read_chain_status(
                tenant,
                job_id,
                drain_row_time(
                    recorded_enqueue_time_ms,
                    attempt_number,
                    parent_start_time_ms,
                ),
                |status| !status.is_terminal() && status.current_attempt == Some(attempt_number),
            )
            .await?;
        let status = match status_raw {
            Some(raw) => match decode_job_status_owned(&raw) {
                Ok(status)
                    if matches!(
                        status.kind,
                        JobStatusKind::Succeeded | JobStatusKind::Failed | JobStatusKind::Cancelled
                    ) =>
                {
                    drop_and_release(state);
                    return Ok(());
                }
                Ok(status) => status,
                Err(_) => {
                    drop_and_release(state);
                    return Ok(());
                }
            },
            None => {
                drop_and_release(state);
                return Ok(());
            }
        };

        // The status record knows the job's enqueue time even when the task
        // row does not, so the reads and rows below use it.
        let job_enqueue_time_ms = status.enqueue_time_ms.or(recorded_enqueue_time_ms);

        // A CheckRateLimit is only current for the attempt the job status
        // schedules; one for another attempt is a remnant of an earlier chain.
        // Drop it and release its holders.
        if status.current_attempt != Some(attempt_number) {
            drop_and_release(state);
            return Ok(());
        }

        // Duplicate-materialization guard, mirroring handle_request_ticket: a
        // Running status at this attempt, an attempt already continued by this
        // iteration's batch, or a live terminal row elsewhere in the keyspace
        // (rows this batch already consumed are excluded — their deletes are
        // uncommitted, so a durable read still sees them) all mean the chain
        // already materialized through another copy of this continuation. The
        // batch-wide exclusion is what lets exactly one of N same-start peers
        // claimed into this batch proceed: earlier peers defer to the
        // still-live later ones, and the last sees only tombstoned evidence.
        // Drop WITHOUT releasing holders — the live chain owns them under the
        // same task id.
        let attempt_key = (tenant.to_string(), job_id.to_string(), attempt_number);
        if self
            .attempt_already_materialized(
                state,
                &status,
                &attempt_key,
                check_task_group,
                priority,
                parent_start_time_ms,
            )
            .await?
        {
            tracing::warn!(
                tenant = %tenant,
                job_id = %job_id,
                task_id = %check_task_id,
                attempt = attempt_number,
                "dropping duplicate CheckRateLimit; the attempt's chain already has a live terminal row or is running"
            );
            return Ok(());
        }

        // Load job info to get the full limits list
        let maybe_job = self
            .read_job_info(tenant, job_id, job_enqueue_time_ms)
            .await?;
        let job_view = match maybe_job {
            Some(bytes) => match JobView::new(bytes) {
                Ok(v) => v,
                Err(_) => {
                    // Drop the task and release any concurrency holders it
                    // carries from earlier chained limits. Symmetric with the
                    // missing-job_info path below and with handle_run_attempt.
                    drop_and_release(state);
                    return Ok(());
                }
            },
            None => {
                // Job missing — drop the task and release any concurrency
                // holders it carries from earlier chained limits.
                drop_and_release(state);
                return Ok(());
            }
        };

        // Check the rate limit via Gubernator
        let rate_limit_result = self.check_gubernator_rate_limit(rate_limit).await;

        match rate_limit_result {
            Ok(result) if result.under_limit => {
                // Rate limit passed! Proceed to next limit or RunAttempt.
                // Keep the parent's start_time so the follow-up retains its
                // broker-ordering position; dodge the just-deleted
                // CheckRateLimit's tombstone via a fresh `epoch_ms`.
                let task_key_epoch_ms = now_ms.max(parent_epoch_ms + 1);
                let chain_result = self
                    .enqueue_limit_task_at_index(
                        &mut DbWriteBatcher::new(&self.db, &mut state.batch),
                        LimitTaskParams {
                            tenant,
                            task_id: check_task_id,
                            job_id,
                            attempt_number,
                            relative_attempt_number: check_relative_attempt_number,
                            limit_index: (limit_index + 1) as usize,
                            limits: &job_view.limits(),
                            priority,
                            scheduled_at_ms: parent_start_time_ms,
                            task_key_epoch_ms,
                            now_ms,
                            job_enqueue_time_ms,
                            held_queues: held_queues.clone(),
                            task_group: check_task_group,
                            skip_try_reserve: false,
                            scheduled_refreshes: &mut state.scheduled_refreshes,
                        },
                    )
                    .await?;
                let written_start_ms = chain_result
                    .written_task
                    .as_ref()
                    .map(|written| written.start_time_ms);
                if let Some(written) = chain_result.written_task {
                    state.note_followup_task(written.key);
                }
                // Track any immediate grants for rollback if DB write fails
                for (queue, task_id) in chain_result.grants {
                    state
                        .grants_to_rollback
                        .push((tenant.clone(), queue, task_id));
                }
                if let Some(task_key_start_ms) = written_start_ms
                    && let Some(transition) = self
                        .retarget_scheduled_task_key(
                            &mut DbWriteBatcher::new(&self.db, &mut state.batch),
                            tenant,
                            job_id,
                            attempt_number,
                            task_key_start_ms,
                            job_enqueue_time_ms,
                        )
                        .await?
                {
                    state.background_action_transitions.push(transition);
                }
            }
            Ok(result) => {
                // Over limit - schedule retry
                let max_retries = rate_limit.retry_max_retries;
                if max_retries > 0 && retry_count >= max_retries {
                    tracing::warn!(
                        job_id = %job_id,
                        retry_count = retry_count,
                        max_retries = max_retries,
                        "rate limit check exceeded max retries"
                    );
                    // Drop the task and release any concurrency holders it
                    // carries from earlier chained limits. Without this, a
                    // stranded holder permanently consumes a slot for the
                    // queue.
                    for q in held_queues.iter() {
                        let queue = q.clone();
                        state
                            .batch
                            .delete(concurrency_holder_key(tenant, &queue, check_task_id));
                        state.holder_releases.push((
                            tenant.to_string(),
                            queue,
                            check_task_id.to_string(),
                        ));
                    }
                    return Ok(());
                }

                let retry_backoff = self.calculate_rate_limit_backoff(
                    rate_limit,
                    retry_count,
                    result.reset_time_ms,
                    now_ms,
                );
                let retry_key = self.schedule_rate_limit_retry(
                    &mut DbWriteBatcher::new(&self.db, &mut state.batch),
                    tenant,
                    check_task_id,
                    job_id,
                    attempt_number,
                    check_relative_attempt_number,
                    limit_index,
                    rate_limit,
                    retry_count,
                    started_at_ms,
                    priority,
                    held_queues,
                    retry_backoff,
                    parent_epoch_ms,
                    check_task_group,
                    job_enqueue_time_ms,
                )?;
                state.note_followup_task(retry_key);
                // Point the job status at the retry row's start time so
                // status-driven lookups (cancel, expedite, reimport, and this
                // handler's own duplicate guard) can find the parked row.
                if let Some(transition) = self
                    .retarget_scheduled_task_key(
                        &mut DbWriteBatcher::new(&self.db, &mut state.batch),
                        tenant,
                        job_id,
                        attempt_number,
                        retry_backoff,
                        job_enqueue_time_ms,
                    )
                    .await?
                {
                    state.background_action_transitions.push(transition);
                }
            }
            Err(e) => {
                tracing::warn!(job_id = %job_id, error = %e, "gubernator rate limit check failed, will retry");
                let retry_backoff = now_ms + rate_limit.retry_initial_backoff_ms;
                let retry_key = self.schedule_rate_limit_retry(
                    &mut DbWriteBatcher::new(&self.db, &mut state.batch),
                    tenant,
                    check_task_id,
                    job_id,
                    attempt_number,
                    check_relative_attempt_number,
                    limit_index,
                    rate_limit,
                    retry_count,
                    started_at_ms,
                    priority,
                    held_queues,
                    retry_backoff,
                    parent_epoch_ms,
                    check_task_group,
                    job_enqueue_time_ms,
                )?;
                state.note_followup_task(retry_key);
                if let Some(transition) = self
                    .retarget_scheduled_task_key(
                        &mut DbWriteBatcher::new(&self.db, &mut state.batch),
                        tenant,
                        job_id,
                        attempt_number,
                        retry_backoff,
                        job_enqueue_time_ms,
                    )
                    .await?
                {
                    state.background_action_transitions.push(transition);
                }
            }
        }

        // Every branch above continued this attempt's chain into the batch --
        // a chain continuation, a parked deferral, or a rate-limit retry.
        state.materialized_attempts.insert(attempt_key);

        Ok(())
    }

    /// Process a RefreshFloatingLimit task: create lease and add to refresh output.
    fn handle_refresh_floating_limit(
        &self,
        state: &mut DequeueIterationState,
        refresh_out: &mut Vec<LeasedRefreshTask>,
        task_key: &[u8],
        decoded: &DecodedTask,
        worker_id: &str,
        expiry_ms: i64,
    ) -> Result<(), JobStoreShardError> {
        let rfl = decoded.as_refresh_floating_limit().ok_or_else(|| {
            JobStoreShardError::Codec("expected RefreshFloatingLimit variant".to_string())
        })?;
        let task_id = rfl.task_id().unwrap_or_default();

        // Build lease from the task
        let lease_key = leased_task_key(task_id);
        let task = decoded.to_task()?;
        let record = LeaseRecord {
            worker_id: worker_id.to_string(),
            task,
            expiry_ms,
            started_at_ms: 0, // not applicable for RefreshFloatingLimit tasks
        };
        let leased_value = encode_lease(&record);
        self.leases.expect_written(task_id, expiry_ms);
        state.leases_written.push(task_id.to_string());
        state.batch.put(&lease_key, &leased_value);
        state.batch.delete(task_key);

        // Materialize fields needed for the response
        let metadata = crate::codec::fb_kv_pairs_to_owned(rfl.metadata());

        refresh_out.push(LeasedRefreshTask {
            task_id: task_id.to_string(),
            tenant_id: rfl.tenant().unwrap_or_default().to_string(),
            queue_key: rfl.queue_key().unwrap_or_default().to_string(),
            current_max_concurrency: rfl.current_max_concurrency(),
            last_refreshed_at_ms: rfl.last_refreshed_at_ms(),
            metadata,
            task_group: rfl.task_group().unwrap_or_default().to_string(),
        });
        state.ack_deleted(task_key);

        Ok(())
    }

    /// Process a RunAttempt task: check cancellation, create lease, mark running.
    async fn handle_run_attempt(
        &self,
        state: &mut DequeueIterationState,
        task_key: &[u8],
        decoded: &DecodedTask,
        worker_id: &str,
        now_ms: i64,
        expiry_ms: i64,
    ) -> Result<(), JobStoreShardError> {
        let ra = decoded
            .as_run_attempt()
            .ok_or_else(|| JobStoreShardError::Codec("expected RunAttempt variant".to_string()))?;
        let task_id = ra.id().unwrap_or_default();
        let tenant = ra.tenant().unwrap_or_default();
        let job_id = ra.job_id().unwrap_or_default();
        let attempt_number = ra.attempt_number();
        let relative_attempt_number = ra.relative_attempt_number();

        // [SILO-DEQ-2] Look up job info; if missing, delete the task and skip
        let drain_time_ms = match (decoded.job_enqueue_time_ms(), parse_task_key(task_key)) {
            (None, Some(parsed)) => {
                drain_row_time(None, attempt_number, parsed.start_time_ms as i64)
            }
            (recorded, _) => recorded,
        };
        let maybe_job = self.read_job_info(tenant, job_id, drain_time_ms).await?;
        let Some(job_bytes) = maybe_job else {
            // Job missing — drop the task and release any concurrency holders
            // it acquired at enqueue time. Without this, a stranded holder
            // permanently consumes a slot for the queue.
            state.batch.delete(task_key);
            state.ack_deleted(task_key);
            if let Some(held) = ra.held_queues() {
                for q in held.iter() {
                    let queue = q.to_string();
                    state
                        .batch
                        .delete(concurrency_holder_key(tenant, &queue, task_id));
                    state
                        .holder_releases
                        .push((tenant.to_string(), queue, task_id.to_string()));
                }
            }
            tracing::warn!(
                tenant = %tenant,
                job_id = %job_id,
                task_id = %task_id,
                "dropped RunAttempt for missing job_info; released held concurrency queues",
            );
            return Ok(());
        };

        // Note: No cancelled check here. Cancelled jobs' tasks are eagerly removed
        // by cancel_job. If a stale task appears (e.g., retry after cancel), it will
        // be leased normally and the worker discovers cancellation via heartbeat.

        let view = JobView::new(job_bytes)?;

        // [SILO-DEQ-CONC] Implicit: If job requires concurrency, task must hold all required queues.
        // This is guaranteed by construction: RunAttempt tasks are only created when concurrency
        // is granted (at enqueue or grant_next), with held_queues populated.

        // Double-dispatch guard: dispatch is about to write this task's lease
        // record, so a still-live lease there means the task id was already
        // dispatched. Repeats that can only be a duplicate materialization are
        // DROPPED -- deleted in the batch and acknowledged to the broker like
        // a delivered row, never delivered:
        //
        // - An in-batch repeat: one LeaseTasks call carries one worker for
        //   its whole iteration and the broker never yields a key twice in
        //   one claim, so a repeated task id is always a second row.
        // - A stored live lease held by a DIFFERENT worker while this row is
        //   still durably present: the leased dispatch deleted its own row in
        //   its commit, so a surviving row is a second materialization. When
        //   the row is durably ABSENT (only a stale broker-buffer entry
        //   survives, the redispatch shape a dequeue future dropped
        //   mid-commit produces), the dispatch is the lost-response recovery
        //   and delivers via overwrite.
        //
        // A stored live lease held by the SAME worker keeps overwrite
        // semantics: that is the requeue-after-ambiguous-commit recovery,
        // re-delivering the task to its rightful owner, and the client's
        // duplicate-delivery dedup contains the case where the first copy did
        // arrive. Guard read/decode failures never turn into drops -- on any
        // uncertainty the dispatch delivers.
        let mut drop_source: Option<crate::metrics::LeaseOverwriteSource> = None;
        if state.leased_task_ids.contains(task_id) {
            tracing::warn!(
                tenant = %tenant,
                job_id = %job_id,
                task_id = %task_id,
                worker_id = %worker_id,
                action = "dropped",
                "RunAttempt task leased twice within one dequeue iteration; \
                 dropping the duplicate row",
            );
            drop_source = Some(crate::metrics::LeaseOverwriteSource::Batch);
        } else {
            match self.db.get(&leased_task_key(task_id)).await {
                Ok(Some(existing_bytes)) => match crate::codec::decode_lease(existing_bytes) {
                    Ok(existing) => {
                        let remaining_lease_ms = existing.expiry_ms() - now_ms;
                        if remaining_lease_ms > 0 {
                            let row_durably_present = if existing.worker_id() == worker_id {
                                false
                            } else {
                                match self.db.get(&task_key).await {
                                    Ok(present) => present.is_some(),
                                    Err(e) => {
                                        tracing::debug!(
                                            task_id = %task_id,
                                            error = %e,
                                            "lease guard row-presence read failed; delivering via overwrite",
                                        );
                                        false
                                    }
                                }
                            };
                            let action = if row_durably_present {
                                drop_source = Some(crate::metrics::LeaseOverwriteSource::Stored);
                                "dropped"
                            } else {
                                "overwritten"
                            };
                            tracing::warn!(
                                tenant = %tenant,
                                job_id = %job_id,
                                task_id = %task_id,
                                existing_worker_id = %existing.worker_id(),
                                new_worker_id = %worker_id,
                                remaining_lease_ms,
                                action,
                                "dispatching RunAttempt over a still-live existing lease; \
                                 possible double dispatch",
                            );
                            if let Some(m) = &self.metrics {
                                m.record_task_lease_overwrite(
                                    self.name(),
                                    decoded.task_group(),
                                    crate::metrics::LeaseOverwriteSource::Stored,
                                );
                            }
                        }
                    }
                    Err(e) => tracing::debug!(
                        task_id = %task_id,
                        error = %e,
                        "lease-overwrite guard could not decode existing lease record",
                    ),
                },
                Ok(None) => {}
                Err(e) => tracing::debug!(
                    task_id = %task_id,
                    error = %e,
                    "lease-overwrite guard read failed",
                ),
            }
        }
        if let Some(source) = drop_source {
            if let Some(m) = &self.metrics {
                if source == crate::metrics::LeaseOverwriteSource::Batch {
                    m.record_task_lease_overwrite(self.name(), decoded.task_group(), source);
                }
                m.record_task_lease_duplicate_drop(self.name(), decoded.task_group(), source);
            }
            state.batch.delete(task_key);
            state.ack_deleted(task_key);
            return Ok(());
        }
        state.leased_task_ids.insert(task_id.to_string());
        state.leases_written.push(task_id.to_string());
        // Delivery is this batch materializing (and dispatching) the attempt.
        // Recording it in the seen-set is what keeps a co-claimed duplicate
        // grant source from re-continuing the chain: this row is about to be
        // tombstoned (excluded from the guard's durable scan) and the
        // status/lease writes below are uncommitted, so a durable read alone
        // would conclude the attempt was never materialized.
        state.materialized_attempts.insert((
            tenant.to_string(),
            job_id.to_string(),
            attempt_number,
        ));

        // [SILO-DEQ-3] Delete task from task queue
        state.batch.delete(task_key);

        let task = decoded.to_task()?;
        let (attempt_val, background_action_transition) = self
            .write_lease_and_attempt(
                &mut state.batch,
                worker_id,
                &task,
                task_id,
                tenant,
                job_id,
                attempt_number,
                relative_attempt_number,
                now_ms,
                expiry_ms,
                Some(&view),
            )
            .await?;
        if let Some(transition) = background_action_transition {
            state.background_action_transitions.push(transition);
        }

        // Construct AttemptView directly from encoded bytes (no DB readback needed)
        state
            .pending_attempts
            .push((tenant.to_string(), view, attempt_val));
        state.ack_deleted(task_key);

        // Track for DST event emission after commit
        state.leased_tasks_for_dst.push((
            tenant.to_string(),
            job_id.to_string(),
            task_id.to_string(),
        ));

        // Record ready-to-start and leasable-to-start latency metrics
        if let (Some(m), Some(parsed)) = (&self.metrics, parse_task_key(task_key)) {
            let latency_ms = (now_ms - parsed.start_time_ms as i64).max(0) as f64;
            m.record_ready_to_start_latency_ms(self.name(), decoded.task_group(), latency_ms);
            m.record_leasable_to_start_latency_ms(
                self.name(),
                decoded.task_group(),
                leasable_to_start_latency_ms(&parsed, now_ms),
            );
        }

        Ok(())
    }

    /// Peek up to `max_tasks` available tasks (time <= now), without deleting them.
    pub async fn peek_tasks(
        &self,
        task_group: &str,
        max_tasks: usize,
    ) -> Result<Vec<Task>, JobStoreShardError> {
        let (tasks, _keys) = self.scan_ready_tasks(task_group, max_tasks).await?;
        Ok(tasks)
    }

    /// Internal: scan up to `max_tasks` ready tasks and return them with their keys.
    pub(crate) async fn scan_ready_tasks(
        &self,
        task_group: &str,
        max_tasks: usize,
    ) -> Result<(Vec<Task>, Vec<Vec<u8>>), JobStoreShardError> {
        if max_tasks == 0 {
            return Ok((Vec::new(), Vec::new()));
        }

        // Scan tasks under tasks/{task_group}/ using binary storekey encoding
        let start = crate::keys::task_group_prefix(task_group);
        let end = crate::keys::end_bound(&start);
        let mut iter = self
            .db
            .scan_with_options::<Vec<u8>, _>(start..end, &crate::scan_options())
            .await?;

        let mut tasks: Vec<Task> = Vec::with_capacity(max_tasks);
        let mut keys: Vec<Vec<u8>> = Vec::with_capacity(max_tasks);
        let now_ms = now_epoch_ms();
        while tasks.len() < max_tasks {
            let maybe_kv = iter.next().await?;
            let Some(kv) = maybe_kv else {
                break;
            };

            // Parse task key to extract timestamp for time cutoff
            let Some(parsed_key) = crate::keys::parse_task_key(&kv.key) else {
                continue;
            };

            // Enforce time cutoff: only keys with ts <= now_ms
            if parsed_key.start_time_ms > now_ms as u64 {
                continue;
            }

            let task = match decode_task(&kv.value) {
                Ok(t) => t,
                Err(_) => continue, // Skip malformed tasks
            };
            tasks.push(task);
            keys.push(kv.key.to_vec());
        }

        Ok((tasks, keys))
    }
}

/// Milliseconds a task spent leasable — eligible for a worker to pick up — before
/// being leased at `now_ms`, clamped to ≥ 0.
///
/// The leasable moment is `max(start_time_ms, epoch_ms)`: `start_time_ms` is the
/// scheduled start (preserved through concurrency-limit chains), and `epoch_ms` is
/// the write-time disambiguator, so whichever is later is when the task actually
/// became eligible. This relies on every `RunAttempt` key stamping `epoch_ms` at
/// write time or later; `CheckRateLimit` keys may carry a back-dated
/// `parent_epoch_ms + 1` via `rate_limit_retry_epoch_ms`, but those are never
/// leased as `RunAttempt`.
fn leasable_to_start_latency_ms(parsed: &ParsedTaskKey, now_ms: i64) -> f64 {
    let leasable_ms = parsed.start_time_ms.max(parsed.epoch_ms) as i64;
    (now_ms - leasable_ms).max(0) as f64
}

#[cfg(test)]
mod claimed_inflight_guard_tests {
    //! Unit tests for [`ClaimedInflightGuard`].
    //!
    //! These exercise the RAII contract directly: Drop must release in-flight
    //! reservations on the broker registry iff the guard was not disarmed.
    //! Integration coverage (a real `dequeue` future being cancelled) is more
    //! expensive to stage deterministically; these unit tests pin the same
    //! invariant at the type level so any future refactor that breaks Drop or
    //! disarm fails CI before the integration cost catches up to it.
    use super::*;
    use crate::codec::{decode_task_validated, encode_task};
    use crate::instrumented_db::InstrumentedDb;
    use crate::shard_range::ShardRange;
    use std::sync::Arc;

    fn sample_broker_task(task_group: &str, job_id: &str) -> BrokerTask {
        let task = Task::RunAttempt {
            id: format!("task-{job_id}"),
            tenant: "-".to_string(),
            job_id: job_id.to_string(),
            attempt_number: 1,
            relative_attempt_number: 1,
            held_queues: vec![],
            task_group: task_group.to_string(),
        };
        let key = crate::keys::task_key(task_group, 1, 0, job_id, 1, 1);
        let decoded = decode_task_validated(encode_task(&task)).expect("decode task");
        BrokerTask { key, decoded }
    }

    async fn build_registry() -> Arc<TaskBrokerRegistry> {
        let store = Arc::new(slatedb::object_store::memory::InMemory::new());
        let db = slatedb::DbBuilder::new("test", store)
            .build()
            .await
            .expect("open in-memory db");
        let db = InstrumentedDb::new(Arc::new(db), tracing::Span::none());
        TaskBrokerRegistry::new(
            db,
            "shard".to_string(),
            None,
            ShardRange::full(),
            crate::task_broker::BrokerSettings {
                tombstone_revive_after_generations:
                    crate::settings::DEFAULT_BROKER_TOMBSTONE_REVIVE_AFTER_GENERATIONS,
                full_rescan_interval: std::time::Duration::from_millis(
                    crate::settings::DEFAULT_BROKER_FULL_RESCAN_INTERVAL_MS,
                ),
                keyed_read_min_lag_ms: crate::settings::DEFAULT_BROKER_KEYED_READ_MIN_LAG_MS,
                keyed_read_max_keys: crate::settings::DEFAULT_BROKER_KEYED_READ_MAX_KEYS as usize,
            },
        )
    }

    /// Drop without disarm releases in-flight on the broker registry.
    ///
    /// This is the leak path commit 1c7f047 closed: if `dequeue` is cancelled
    /// or panics after `claim_ready`, neither `ack_durable` nor `requeue` runs
    /// and the claimed keys sit in `inflight` forever (no TTL).
    #[tokio::test]
    async fn drop_without_disarm_releases_inflight() {
        let brokers = build_registry().await;
        let bt = sample_broker_task("tg-drop", "j1");
        brokers.seed_inflight_for_test("tg-drop", vec![bt.key.clone()]);
        assert_eq!(brokers.inflight_len(), 1);

        {
            let _guard = ClaimedInflightGuard::new(&brokers, vec![bt]);
            // No disarm — drop fires at end of scope.
        }

        assert_eq!(
            brokers.inflight_len(),
            0,
            "Drop must release inflight when guard was not disarmed",
        );
    }

    /// `disarm()` neutralizes the guard: Drop becomes a no-op so the normal
    /// ack/requeue path retains control of the in-flight reservation.
    ///
    /// Without this contract every normal exit would double-release, racing
    /// the `ack_durable` / `requeue` calls that follow disarm.
    #[tokio::test]
    async fn disarm_neutralizes_guard_drop() {
        let brokers = build_registry().await;
        let bt = sample_broker_task("tg-disarm", "j2");
        brokers.seed_inflight_for_test("tg-disarm", vec![bt.key.clone()]);
        assert_eq!(brokers.inflight_len(), 1);

        {
            let mut guard = ClaimedInflightGuard::new(&brokers, vec![bt]);
            let returned = guard.disarm();
            assert_eq!(returned.len(), 1, "disarm returns the claimed batch");
            // Drop now fires on the empty guard — no-op.
        }

        assert_eq!(
            brokers.inflight_len(),
            1,
            "Disarmed guard's Drop must NOT release inflight",
        );
    }

    /// Drop on an empty batch is a no-op (defensive against future callers
    /// that might construct the guard before claim_ready returns anything).
    #[tokio::test]
    async fn drop_on_empty_batch_is_noop() {
        let brokers = build_registry().await;
        {
            let _guard = ClaimedInflightGuard::new(&brokers, vec![]);
        }
        assert_eq!(brokers.inflight_len(), 0);
    }
}

#[cfg(test)]
mod leasable_latency_tests {
    //! Unit tests for [`leasable_to_start_latency_ms`], pinning which task-key
    //! field the leasable moment is measured from for each key shape.
    use crate::keys::ParsedTaskKey;

    fn parsed_key(start_time_ms: u64, epoch_ms: u64) -> ParsedTaskKey {
        ParsedTaskKey {
            task_group: "default".to_string(),
            start_time_ms,
            priority: 0,
            job_id: "job-1".to_string(),
            attempt: 1,
            epoch_ms,
        }
    }

    /// Concurrency-granted shape: the task was re-emitted after a grant, so its
    /// write-time `epoch_ms` exceeds the preserved original `start_time_ms`.
    /// Latency measures from the grant, not the original schedule.
    #[test]
    fn epoch_dominant_key_measures_from_epoch() {
        let parsed = parsed_key(1_000, 5_000);
        assert_eq!(super::leasable_to_start_latency_ms(&parsed, 5_250), 250.0);
    }

    /// Future-scheduled shape: a directly-enqueued task whose scheduled start
    /// is past its write time. Latency measures from the scheduled start.
    #[test]
    fn start_time_dominant_key_measures_from_start_time() {
        let parsed = parsed_key(10_000, 2_000);
        assert_eq!(super::leasable_to_start_latency_ms(&parsed, 10_100), 100.0);
    }

    /// A lease can race slightly ahead of the leasable moment (clock skew,
    /// scheduled start still in the future); latency clamps to zero.
    #[test]
    fn latency_clamps_to_zero() {
        let parsed = parsed_key(10_000, 2_000);
        assert_eq!(super::leasable_to_start_latency_ms(&parsed, 9_900), 0.0);
    }
}
