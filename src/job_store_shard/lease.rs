//! Lease management: heartbeat, outcome reporting, and expired lease reaping.

use std::collections::BTreeSet;

use slatedb::WriteBatch;
use slatedb::config::WriteOptions;
use uuid::Uuid;

use crate::codec::{
    decode_floating_limit_state, decode_lease, encode_attempt, encode_floating_limit_state,
    encode_lease_for_job,
};
use crate::drain_rows::{DrainRow, DrainRowWrites};
use crate::dst_events::{self, DstEvent};
use crate::job::{FloatingLimitState, JobStatus, JobView};
use crate::job_attempt::{AttemptOutcome, AttemptStatus, JobAttempt};
use crate::job_store_shard::counters::BackgroundActionMetricTransition;
use crate::job_store_shard::helpers::{DbWriteBatcher, WriteBatcher, now_epoch_ms};
use crate::job_store_shard::holder_release_guard::PendingHolderReleaseGuard;
use crate::job_store_shard::{
    JobStoreShard, JobStoreShardError, LimitTaskParams, ScheduledRefreshes,
};
use crate::keys::{
    MetadataIndexValue, ParsedConcurrencyHolderKey, attempt_key, concurrency_holder_key,
    concurrency_holders_tenant_prefix, drain_info_key, end_bound, floating_limit_state_key,
    idx_enqueue_time_key, idx_metadata_key, job_cancelled_key, job_info_key, leased_task_key,
    parse_attempt_key, parse_concurrency_holder_key, parse_lease_key,
};
use crate::lease_index::{FullScanSchedule, ScannedLease};
use crate::task::{DEFAULT_LEASE_MS, HeartbeatResult};
use tracing::{debug, info_span};

/// A job whose rows [`JobStoreShard::revive_terminal_job_records`] re-put
/// without a TTL.
pub(crate) struct RevivedJob {
    pub view: JobView,
    /// The highest attempt number the job has run: the caller's bound when
    /// it gave one, else the highest attempt row found.
    pub highest_attempt: u32,
}

/// What one pass of the lease reaper over a shard did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LeaseReapPass {
    /// Expired leases reaped.
    pub reaped: usize,
    /// Whether the pass scanned the whole lease range.
    pub full_scan: bool,
    /// Lease rows read by key because the index reported them due.
    pub checked: usize,
    /// Leases a full scan found that the index did not hold, not counting
    /// the scan that first seeds the index.
    pub untracked: usize,
}

/// What the reaper found when it looked at one lease row.
enum LeaseRow {
    /// The row did not decode as a lease the reaper handles.
    Unreadable,
    /// The lease belongs to a tenant outside the shard's range.
    Defunct,
    /// The lease has not expired.
    Live { expiry_ms: i64 },
    /// The lease had expired and the reaper acted on it.
    Reaped,
}

/// A lease row to delete because its tenant is outside the shard's range.
struct DefunctLease {
    key: Vec<u8>,
    /// The lease's index entry as the pass saw it: its task id and expiry.
    entry: Option<(String, i64)>,
}

impl JobStoreShard {
    /// Heartbeat a lease to renew it if the worker id matches. Bumps expiry by DEFAULT_LEASE_MS.
    ///
    /// [SILO-HB-3]: Heartbeat ALWAYS renews the lease, even for cancelled jobs.
    /// Worker discovers cancellation from the heartbeat response
    /// Worker can keep heartbeating during graceful shutdown until they report completion.
    pub async fn heartbeat_task(
        &self,
        worker_id: &str,
        task_id: &str,
    ) -> Result<HeartbeatResult, JobStoreShardError> {
        // [SILO-HB-2] Directly read the lease for this task id
        let key = leased_task_key(task_id);
        let maybe_raw = self.db.get(&key).await?;
        let Some(value_bytes) = maybe_raw else {
            return Err(JobStoreShardError::LeaseNotFound(task_id.to_string()));
        };

        let decoded = decode_lease(value_bytes)?;

        // [SILO-HB-1] Check worker id matches
        let current_owner = decoded.worker_id();
        if current_owner != worker_id {
            return Err(JobStoreShardError::LeaseOwnerMismatch {
                task_id: task_id.to_string(),
                expected: current_owner.to_string(),
                got: worker_id.to_string(),
            });
        }

        // Extract tenant and job_id from the lease (authoritative source)
        let tenant = decoded.tenant().to_string();
        let job_id = decoded.job_id().to_string();

        // [SILO-HB-3] Renew by creating new record with updated expiry
        let new_expiry_ms = now_epoch_ms() + DEFAULT_LEASE_MS;
        let task = decoded.to_task()?;
        let record = crate::task::LeaseRecord {
            worker_id: worker_id.to_string(),
            task,
            expiry_ms: new_expiry_ms,
            started_at_ms: decoded.started_at_ms(),
        };
        let value = encode_lease_for_job(&record, decoded.job_enqueue_time_ms());

        let mut batch = WriteBatch::new();
        batch.put(&key, &value);
        self.db
            .write_with_options(
                batch,
                &WriteOptions {
                    await_durable: true,
                    ..Default::default()
                },
            )
            .await?;
        self.leases.confirm_written(task_id, new_expiry_ms);

        // Check cancellation status to return in response
        // Worker discovers cancellation via heartbeat response per Alloy spec
        let cancelled_at_ms = self.get_job_cancellation(&tenant, &job_id).await?;

        Ok(HeartbeatResult {
            cancelled: cancelled_at_ms.is_some(),
            cancelled_at_ms,
        })
    }

    /// Report the outcome of a running attempt identified by task id.
    /// Removes the lease and finalizes the attempt state.
    pub async fn report_attempt_outcome(
        &self,
        task_id: &str,
        outcome: AttemptOutcome,
    ) -> Result<(), JobStoreShardError> {
        // [SILO-SUCC-1][SILO-FAIL-1][SILO-RETRY-1] Load lease; must exist
        let leased_task_key = leased_task_key(task_id);
        let maybe_raw = self.db.get(&leased_task_key).await?;
        let Some(value_bytes) = maybe_raw else {
            return Err(JobStoreShardError::LeaseNotFound(task_id.to_string()));
        };

        let decoded = decode_lease(value_bytes)?;

        // Extract fields using zero-copy accessors
        let tenant = decoded.tenant().to_string();
        let job_id = decoded.job_id().to_string();
        let attempt_number = decoded.attempt_number();
        let relative_attempt_number = decoded.relative_attempt_number();
        let held_queues_local = decoded.held_queues(); // Only allocation needed
        let task_group = decoded.task_group().to_string();
        let lease_expiry_ms = decoded.expiry_ms();
        // Where the job's drain rows are, when the lease recorded it.
        let job_enqueue_time_ms = decoded.job_enqueue_time_ms();

        // Decrement active lease counter
        if let Some(ref m) = self.metrics {
            m.dec_task_leases_active(&self.name, &task_group);
        }

        let now_ms = now_epoch_ms();
        // The row-TTL deadline for terminal records depends on which terminal
        // status the job reaches — `completed_job_expire_s` for Succeeded,
        // `terminal_job_expire_s` for Failed/Cancelled. We resolve it inside
        // each terminal branch below via `self.terminal_expire_ts(kind, now_ms)`.
        let mut terminal_expire_ts: Option<i64> = None;
        let attempt_status = match &outcome {
            AttemptOutcome::Success { result } => AttemptStatus::Succeeded {
                finished_at_ms: now_ms,
                result: result.clone(),
            },
            AttemptOutcome::Error { error_code, error } => AttemptStatus::Failed {
                finished_at_ms: now_ms,
                error_code: error_code.clone(),
                error: error.clone(),
            },
            AttemptOutcome::Cancelled => AttemptStatus::Cancelled {
                finished_at_ms: now_ms,
            },
        };
        let attempt_key = attempt_key(&tenant, &job_id, attempt_number);

        // started_at_ms is stored on the lease record, so no extra DB read needed
        let started_at_ms = decoded.started_at_ms();

        let attempt = JobAttempt {
            job_id: job_id.clone(),
            attempt_number,
            relative_attempt_number,
            task_id: task_id.to_string(),
            started_at_ms,
            status: attempt_status,
        };
        let attempt_val = encode_attempt(&attempt);

        // Atomically update attempt and remove lease.
        // Note: the attempt put is deferred until after we determine whether the
        // job reached a terminal status, so that we can apply the row TTL only
        // to attempts of terminal jobs.
        let mut batch = WriteBatch::new();
        // [SILO-SUCC-2][SILO-FAIL-2][SILO-RETRY-2] Release lease
        batch.delete(&leased_task_key);

        let mut job_missing_error: Option<JobStoreShardError> = None;
        // Whether a retry was scheduled, and the key of the task row it wrote.
        let mut followup_scheduled = false;
        let mut followup_task_key: Option<Vec<u8>> = None;
        // Track grants from retry scheduling for rollback if DB write fails
        let mut retry_grants: Vec<(String, String)> = Vec::new();
        let mut retry_scheduled_refreshes = ScheduledRefreshes::default();
        let mut background_action_transitions: Vec<BackgroundActionMetricTransition> = Vec::new();
        // Track the new job status for DST event emission
        let mut new_job_status_for_dst: Option<String> = None;
        // Whether the job reached a terminal status during this call. Drives
        // both the `expire_terminal_job_records` invocation and the TTL on the
        // new attempt row written below.
        let mut reached_terminal = false;
        // The attempt bound of the terminal status record written below.
        let mut terminal_attempt_bound: Option<u32> = None;

        match &outcome {
            // [SILO-SUCC-3] If success: mark job succeeded now (pure write)
            AttemptOutcome::Success { .. } => {
                let job_status = JobStatus::succeeded(now_ms).with_latest_attempt(attempt_number);
                terminal_expire_ts =
                    self.terminal_expire_ts(crate::job::JobStatusKind::Succeeded, now_ms);
                // No JobView is loaded on the Success/Cancelled branches; the
                // helper falls back to its own JOB_INFO get. The Error branch
                // below already loads `view` and threads it through.
                let written = self
                    .replace_job_status(
                        &mut DbWriteBatcher::new(&self.db, &mut batch),
                        &tenant,
                        &job_id,
                        job_status,
                        terminal_expire_ts,
                        None,
                        job_enqueue_time_ms,
                    )
                    .await?;
                terminal_attempt_bound = written.highest_attempt;
                if let Some(transition) = written.background_action_transition {
                    background_action_transitions.push(transition);
                }
                // Job reached terminal state - include counter in batch
                if let Err(e) = self.increment_completed_jobs_counter(&mut DbWriteBatcher::new(
                    &self.db, &mut batch,
                )) {
                    self.rollback_background_action_metric_gauge_transitions(
                        &background_action_transitions,
                    );
                    return Err(e);
                }
                new_job_status_for_dst = Some("Succeeded".to_string());
                reached_terminal = true;
            }
            // Worker acknowledges cancellation - set job status to Cancelled
            AttemptOutcome::Cancelled => {
                let job_status = JobStatus::cancelled(now_ms).with_latest_attempt(attempt_number);
                terminal_expire_ts =
                    self.terminal_expire_ts(crate::job::JobStatusKind::Cancelled, now_ms);
                let written = self
                    .replace_job_status(
                        &mut DbWriteBatcher::new(&self.db, &mut batch),
                        &tenant,
                        &job_id,
                        job_status,
                        terminal_expire_ts,
                        None,
                        job_enqueue_time_ms,
                    )
                    .await?;
                terminal_attempt_bound = written.highest_attempt;
                if let Some(transition) = written.background_action_transition {
                    background_action_transitions.push(transition);
                }
                // Job reached terminal state - include counter in batch
                if let Err(e) = self.increment_completed_jobs_counter(&mut DbWriteBatcher::new(
                    &self.db, &mut batch,
                )) {
                    self.rollback_background_action_metric_gauge_transitions(
                        &background_action_transitions,
                    );
                    return Err(e);
                }
                new_job_status_for_dst = Some("Cancelled".to_string());
                reached_terminal = true;
            }
            // Error: maybe enqueue next attempt; otherwise mark job failed
            AttemptOutcome::Error { .. } => {
                let mut scheduled_followup: bool = false;

                // Load job info to get priority and retry policy
                let maybe_job = self
                    .read_job_info(&tenant, &job_id, job_enqueue_time_ms)
                    .await?;
                if let Some(jbytes) = maybe_job {
                    let view = JobView::new(jbytes)?;
                    let priority = view.priority();
                    let task_group = view.task_group();
                    let limits = view.limits();
                    // Use relative_attempt_number for retry delay calculation
                    // This ensures retry schedule resets after a job restart
                    let failures_so_far = relative_attempt_number;
                    // [SILO-RETRY-6] A cancelled job gets no retry
                    let job_cancelled = self.is_job_cancelled(&tenant, &job_id).await?;
                    if !job_cancelled
                        && let Some(policy_rt) = view.retry_policy()
                        && let Some(next_time) =
                            crate::retry::next_retry_time_ms(now_ms, failures_so_far, &policy_rt)
                    {
                        // [SILO-RETRY-5] Enqueue new task to DB queue for retry
                        // [SILO-RETRY-5-CONC] Retry task starts with no held queues, so it must
                        // re-acquire any concurrency tickets. Combined with [SILO-RETRY-REL] releasing
                        // the current task's tickets below, this allows other jobs to run during
                        // the retry backoff period.
                        let next_attempt_number = attempt_number + 1;
                        let next_relative_attempt_number = relative_attempt_number + 1;
                        let next_task_id = Uuid::new_v4().to_string();

                        // [SILO-RETRY-5-CONC] Enqueue retry with skip_try_reserve=true.
                        // The old holder is still in-memory (released post-commit), so the
                        // retry must go through the request queue, not get an immediate grant.
                        let retry = self
                            .enqueue_limit_task_at_index(
                                &mut DbWriteBatcher::new(&self.db, &mut batch),
                                LimitTaskParams {
                                    tenant: &tenant,
                                    task_id: &next_task_id,
                                    job_id: &job_id,
                                    attempt_number: next_attempt_number,
                                    relative_attempt_number: next_relative_attempt_number,
                                    limit_index: 0,
                                    limits: &limits,
                                    priority,
                                    // Retry: the user-requested next-run time
                                    // is `next_time`; the task_key starts there
                                    // so the broker picks it up exactly then.
                                    // `next_attempt_number` already differentiates
                                    // this from the prior attempt's task_key, so
                                    // the epoch is just the write time.
                                    scheduled_at_ms: next_time,
                                    task_key_epoch_ms: now_ms,
                                    now_ms,
                                    job_enqueue_time_ms: Some(view.enqueue_time_ms()),
                                    held_queues: Vec::new(),
                                    task_group,
                                    skip_try_reserve: true,
                                    scheduled_refreshes: &mut retry_scheduled_refreshes,
                                },
                            )
                            .await?;
                        retry_grants = retry.grants;
                        followup_task_key = retry.written_task.map(|written| written.key);

                        // [SILO-RETRY-3] Set job status to Scheduled with next attempt time
                        let job_status =
                            JobStatus::scheduled(now_ms, next_time, next_attempt_number);
                        if let Some(transition) = self
                            .set_job_status_with_index(
                                &mut DbWriteBatcher::new(&self.db, &mut batch),
                                &tenant,
                                &job_id,
                                job_status,
                                Some(&view),
                            )
                            .await?
                        {
                            background_action_transitions.push(transition);
                        }
                        scheduled_followup = true;
                        followup_scheduled = true;
                        new_job_status_for_dst = Some("Scheduled".to_string());
                    }
                    // [SILO-FAIL-3] If no follow-up scheduled, mark job as failed (pure write).
                    // A cancelled job ends Cancelled; its attempt keeps the reported error.
                    if !scheduled_followup {
                        let (job_status, terminal_kind, terminal_status_name) = if job_cancelled {
                            (
                                JobStatus::cancelled(now_ms).with_latest_attempt(attempt_number),
                                crate::job::JobStatusKind::Cancelled,
                                "Cancelled",
                            )
                        } else {
                            (
                                JobStatus::failed(now_ms).with_latest_attempt(attempt_number),
                                crate::job::JobStatusKind::Failed,
                                "Failed",
                            )
                        };
                        terminal_expire_ts = self.terminal_expire_ts(terminal_kind, now_ms);
                        let written = self
                            .replace_job_status(
                                &mut DbWriteBatcher::new(&self.db, &mut batch),
                                &tenant,
                                &job_id,
                                job_status,
                                terminal_expire_ts,
                                Some(&view),
                                job_enqueue_time_ms,
                            )
                            .await?;
                        terminal_attempt_bound = written.highest_attempt;
                        if let Some(transition) = written.background_action_transition {
                            background_action_transitions.push(transition);
                        }
                        // Job reached terminal state - include counter in batch
                        if let Err(e) = self.increment_completed_jobs_counter(
                            &mut DbWriteBatcher::new(&self.db, &mut batch),
                        ) {
                            self.rollback_background_action_metric_gauge_transitions(
                                &background_action_transitions,
                            );
                            return Err(e);
                        }
                        new_job_status_for_dst = Some(terminal_status_name.to_string());
                        reached_terminal = true;
                    }
                } else {
                    job_missing_error = Some(JobStoreShardError::JobNotFound(job_id.clone()));
                }
            }
        }

        // Re-put all of the job's *prior* associated records (JOB_INFO,
        // IDX_METADATA, earlier ATTEMPT rows, JOB_CANCELLED) with the TTL.
        // The reported attempt's row is written below, so when it is the
        // job's highest the helper is bounded to the attempts before it. A
        // terminal record that carries a higher bound has attempt rows above
        // the reported one, and the helper is bounded to that instead.
        //
        // Ordering note: this MUST happen before we write the new ATTEMPT row
        // for the current attempt. When the helper's read covers that attempt
        // (a scan of `attempt_prefix` for a job with more earlier attempts
        // than the point-read limit, or key reads up to a bound above it) it
        // reads `self.db`, which reflects committed state, pre-batch — so the
        // row for the current attempt comes back with its old Running status,
        // and would clobber a freshly-batched terminal put on the same key
        // because WriteBatch is last-write-wins per key. Writing the new
        // attempt afterwards lets it win.
        //
        // Concurrency note: another writer cannot mutate this job's
        // attempt rows in parallel — the lease for the running attempt was
        // just deleted earlier in this batch, no other attempt for this
        // job_id can be Running, and the job's terminal status will block
        // dequeue / restart / reimport, so the read sees a stable view.
        let highest_attempt_to_expire = match terminal_attempt_bound {
            Some(bound) if bound > attempt_number => bound,
            _ => attempt_number.saturating_sub(1),
        };
        if reached_terminal
            && let Some(ts) = terminal_expire_ts
            && let Err(e) = self
                .expire_terminal_job_records(
                    &mut DbWriteBatcher::new(&self.db, &mut batch),
                    &tenant,
                    &job_id,
                    ts,
                    Some(highest_attempt_to_expire),
                    job_enqueue_time_ms,
                )
                .await
        {
            self.rollback_background_action_metric_gauge_transitions(
                &background_action_transitions,
            );
            return Err(e);
        }

        // [SILO-SUCC-4][SILO-FAIL-4][SILO-RETRY-4] Update attempt status.
        // Apply TTL to terminal-job attempts so they expire alongside the rest of
        // the job's records. The retry-scheduling branch leaves the attempt
        // without a TTL — the helper re-puts it with one when the job
        // ultimately hits a terminal status.
        match (reached_terminal, terminal_expire_ts) {
            (true, Some(ts)) => {
                use slatedb::config::{PutOptions, Ttl};
                batch.put_with_options(
                    &attempt_key,
                    &attempt_val,
                    &PutOptions {
                        ttl: Ttl::ExpireAt(ts),
                    },
                );
            }
            _ => batch.put(&attempt_key, &attempt_val),
        }

        // [SILO-REL-1][SILO-RETRY-REL] Delete concurrency holders in the batch.
        // In-memory release happens post-commit via atomic_release.
        for queue in &held_queues_local {
            batch.delete(concurrency_holder_key(&tenant, queue, task_id));
        }

        // Cancellation safety: arm a guard with the in-memory releases that the
        // post-commit loop will perform. If the request future is dropped
        // around the `await_durable` commit below, the durable holder delete
        // may land while the in-memory `atomic_release` never runs — a ghost
        // holder. The guard's Drop enqueues each (tenant, queue, task_id) for
        // the reconciler, which re-checks the durable row before releasing.
        let mut release_guard = PendingHolderReleaseGuard::new(&self.concurrency);
        release_guard.extend(
            held_queues_local
                .iter()
                .map(|queue| (tenant.clone(), queue.clone(), task_id.to_string())),
        );

        // Two-phase DST events: emit before write for correct causal ordering,
        // confirm after write succeeds, cancel if write fails.
        let write_op = dst_events::next_write_op();
        dst_events::emit_pending(
            DstEvent::TaskReleased {
                tenant: tenant.to_string(),
                job_id: job_id.clone(),
                task_id: task_id.to_string(),
            },
            write_op,
        );
        if let Some(new_status) = new_job_status_for_dst {
            dst_events::emit_pending(
                DstEvent::JobStatusChanged {
                    tenant: tenant.to_string(),
                    job_id: job_id.clone(),
                    new_status,
                },
                write_op,
            );
        }

        // Commit durable state — write_with_options with await_durable:true blocks
        // until the WAL is flushed to object storage, so no separate flush is needed.
        // A follow-up task row becomes visible to broker scans before that;
        // tell the broker first so such a scan buffers it.
        if let Some(key) = &followup_task_key {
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
            // Commit failed: the batch didn't land, so the durable holders are
            // still present and the in-memory state is already correct. Disarm
            // and discard — no reconciliation needed.
            release_guard.disarm();
            // Rollback any grants made during retry scheduling
            for (queue, grant_task_id) in &retry_grants {
                self.concurrency
                    .rollback_grant(&tenant, queue, grant_task_id);
            }
            self.rollback_background_action_metric_gauge_transitions(
                &background_action_transitions,
            );
            return Err(e.into());
        }
        dst_events::confirm_write(write_op);
        self.leases.release(task_id, lease_expiry_ms);
        self.mark_refresh_pending_groups(retry_scheduled_refreshes.task_groups());
        self.request_grants_for_yielded_queues(&retry_scheduled_refreshes);
        for (queue, grant_task_id) in &retry_grants {
            self.concurrency
                .confirm_grant(&tenant, queue, grant_task_id);
        }

        // Post-commit: release in-memory concurrency counts and signal grant
        // scanner. Drain the guard (leaving it armed-but-empty so its Drop is a
        // no-op) and run the release loop ourselves now that the commit landed.
        for (release_tenant, queue, release_task_id) in release_guard.take_all() {
            let span = info_span!(
                "concurrency.release",
                queue = %queue,
                finished_task_id = %release_task_id
            );
            let _g = span.enter();
            debug!("released ticket for finished task");

            self.concurrency
                .counts()
                .atomic_release(&release_tenant, &queue, &release_task_id);
            self.concurrency.request_grant(&release_tenant, &queue);
        }
        // A follow-up that is ready now wakes the scanner; a future-dated one
        // lowers the broker's recorded next-ready time. A retry that parked
        // on a concurrency request wrote no task row and only wakes it.
        match &followup_task_key {
            Some(key) => self.brokers.notify_task_written(key),
            None if followup_scheduled => self.brokers.wakeup(&task_group),
            None => {}
        }
        if let Some(err) = job_missing_error {
            return Err(err);
        }
        tracing::debug!(task_id = %task_id, "report_attempt_outcome: completed");
        Ok(())
    }

    /// Reap the leases whose expiry has passed, as [`Self::reap_due_leases_at`]
    /// the current time.
    pub async fn reap_due_leases(&self) -> Result<LeaseReapPass, JobStoreShardError> {
        self.reap_due_leases_at(now_epoch_ms()).await
    }

    /// Reap the leases that have expired as of `now_ms`.
    ///
    /// The pass reads, by key, the lease rows the in-memory index reports
    /// due, so it costs nothing while no lease has expired and its cost does
    /// not depend on how many leases the shard has released. On the first
    /// pass after the shard opens, and then as the shard's
    /// [`FullScanSchedule`] says, it scans the whole lease range instead:
    /// that seeds the index, reaps any expired lease the index does not
    /// hold, and deletes leases for tenants outside the shard's range.
    ///
    /// An expired lease fails its attempt with a WORKER_CRASHED error code,
    /// or ends it Cancelled if the job was cancelled; an expired
    /// RefreshFloatingLimit lease resets its floating limit so the refresh
    /// can be scheduled again.
    pub async fn reap_due_leases_at(
        &self,
        now_ms: i64,
    ) -> Result<LeaseReapPass, JobStoreShardError> {
        if self.leases.full_scan_due(now_ms) {
            return self.scan_and_reap_leases(now_ms).await;
        }

        let shard_range = self.get_range();
        let mut pass = LeaseReapPass::default();
        let mut defunct: Vec<DefunctLease> = Vec::new();
        for due in self.leases.due(now_ms) {
            let key = leased_task_key(&due.task_id);
            pass.checked += 1;
            let Some(value) = self.db.get(&key).await? else {
                self.leases.release(&due.task_id, due.expiry_ms);
                continue;
            };
            match self
                .reap_lease_if_expired(&key, value, now_ms, &shard_range)
                .await
            {
                LeaseRow::Live { expiry_ms } => {
                    self.leases.confirm_written(&due.task_id, expiry_ms);
                }
                LeaseRow::Defunct => defunct.push(DefunctLease {
                    key,
                    entry: Some((due.task_id, due.expiry_ms)),
                }),
                LeaseRow::Reaped => pass.reaped += 1,
                // No pass acts on this row, so an entry left in place would
                // be due, and the row read, on every pass.
                LeaseRow::Unreadable => self.leases.release(&due.task_id, due.expiry_ms),
            }
        }
        self.delete_defunct_leases(defunct).await;
        Ok(pass)
    }

    /// Whether [`Self::reap_due_leases_at`] `now_ms` would read anything: a
    /// full scan is due, or the index holds a lease that has expired.
    pub fn lease_reap_is_due(&self, now_ms: i64) -> bool {
        self.leases.full_scan_due(now_ms)
            || self
                .leases
                .next_expiry_ms()
                .is_some_and(|expiry_ms| expiry_ms <= now_ms)
    }

    /// When this shard's reaper scans the whole lease range.
    pub fn lease_full_scan_schedule(&self) -> FullScanSchedule {
        self.leases.full_scan_schedule()
    }

    /// When the reaper's next scan of the whole lease range is due. `None`
    /// until the first pass after the shard opens has run its scan.
    pub fn next_lease_full_scan_ms(&self) -> Option<i64> {
        self.leases.next_full_scan_ms()
    }

    /// The number of leases the reaper's in-memory index holds.
    pub fn tracked_lease_count(&self) -> usize {
        self.leases.len()
    }

    /// Scan every lease row and reap the expired ones, whatever the reaper's
    /// index holds. Returns the number of expired leases reaped.
    pub async fn reap_expired_leases(&self) -> Result<usize, JobStoreShardError> {
        Ok(self.scan_and_reap_leases(now_epoch_ms()).await?.reaped)
    }

    /// Scan the whole lease range: reap expired leases, delete leases for
    /// tenants outside the shard's range, and add every other lease the
    /// index does not hold. A lease the index already holds keeps the entry
    /// its writer gave it.
    async fn scan_and_reap_leases(&self, now_ms: i64) -> Result<LeaseReapPass, JobStoreShardError> {
        let seeded = self.leases.seeded();
        // Opened before the iterator, so the index records every release
        // that lands after the iterator's snapshot.
        let scan = self.leases.begin_full_scan();
        let start = crate::keys::leases_prefix();
        let end = crate::keys::end_bound(&start);
        let mut iter = self
            .db
            .scan_with_options::<Vec<u8>, _>(start..end, &crate::scan_options())
            .await?;

        let shard_range = self.get_range();
        let mut pass = LeaseReapPass {
            full_scan: true,
            ..Default::default()
        };
        let mut defunct: Vec<DefunctLease> = Vec::new();

        while let Some(kv) = iter.next().await? {
            let task_id = parse_lease_key(&kv.key).map(|parsed| parsed.task_id);
            let known = task_id.as_deref().map(|task_id| scan.lookup(task_id));
            if known == Some(ScannedLease::Released) {
                // The row was deleted after the snapshot.
                continue;
            }
            match self
                .reap_lease_if_expired(&kv.key, kv.value, now_ms, &shard_range)
                .await
            {
                LeaseRow::Live { expiry_ms } => {
                    if let Some(task_id) = task_id.as_deref() {
                        scan.seed(task_id, expiry_ms);
                    }
                }
                LeaseRow::Defunct => {
                    let entry = match known {
                        Some(ScannedLease::Tracked { expiry_ms }) => {
                            task_id.map(|task_id| (task_id, expiry_ms))
                        }
                        _ => None,
                    };
                    defunct.push(DefunctLease {
                        key: kv.key.to_vec(),
                        entry,
                    });
                    continue;
                }
                LeaseRow::Reaped => pass.reaped += 1,
                LeaseRow::Unreadable => continue,
            }
            if seeded && !matches!(known, Some(ScannedLease::Tracked { .. })) {
                pass.untracked += 1;
            }
        }

        self.delete_defunct_leases(defunct).await;
        self.leases.record_full_scan(now_ms);
        Ok(pass)
    }

    /// Deal with one lease row as of `now_ms`: reap it if it has expired.
    async fn reap_lease_if_expired(
        &self,
        key: &[u8],
        value: bytes::Bytes,
        now_ms: i64,
        shard_range: &crate::shard_range::ShardRange,
    ) -> LeaseRow {
        let Ok(decoded) = decode_lease(value) else {
            return LeaseRow::Unreadable;
        };

        let lease_tenant = decoded.tenant();
        if !shard_range.contains_tenant(lease_tenant) {
            debug!(
                key = ?key,
                tenant = %lease_tenant,
                range = %shard_range,
                "deleting defunct lease (tenant outside shard range)"
            );
            return LeaseRow::Defunct;
        }

        // [SILO-REAP-1] Pre: Lease exists (we found it)
        // [SILO-REAP-2] Pre: Check if lease has expired
        if decoded.expiry_ms() > now_ms {
            return LeaseRow::Live {
                expiry_ms: decoded.expiry_ms(),
            };
        }

        // Handle RefreshFloatingLimit tasks separately
        if let Some((task_id, queue_key)) = decoded.refresh_floating_limit_info() {
            let _ = self
                .reap_expired_refresh_task(lease_tenant, task_id, queue_key, &decoded)
                .await;
            return LeaseRow::Reaped;
        }

        // Get task_id and job_id using helper methods (for RunAttempt tasks)
        let Some(task_id) = decoded.task_id() else {
            return LeaseRow::Unreadable; // Not a RunAttempt lease
        };
        let job_id = decoded.job_id().to_string();

        // Check if job was cancelled - if so, report Cancelled instead of WORKER_CRASHED
        let was_cancelled = self
            .is_job_cancelled(lease_tenant, &job_id)
            .await
            .unwrap_or(false);

        let outcome = if was_cancelled {
            // Job was cancelled - report as Cancelled (clean termination)
            AttemptOutcome::Cancelled
        } else {
            // [SILO-REAP-3][SILO-REAP-4] Report as worker crashed
            // SILO-REAP-3: Post: Set job status to Failed (via report_attempt_outcome)
            // SILO-REAP-4: Post: Set attempt status to AttemptFailed
            let message = format!(
                "lease expired at {} (now {}), worker={}",
                decoded.expiry_ms(),
                now_ms,
                decoded.worker_id()
            );
            // Readers treat attempt error bytes as msgpack, so encode the
            // message as a msgpack string rather than raw UTF-8.
            let mut error = Vec::new();
            rmp::encode::write_str(&mut error, &message)
                .expect("msgpack encoding into a Vec cannot fail");
            AttemptOutcome::Error {
                error_code: "WORKER_CRASHED".to_string(),
                error,
            }
        };

        // [SILO-REAP-REL] Release lease and update job/attempt status via report_attempt_outcome
        let _ = self.report_attempt_outcome(task_id, outcome).await;
        LeaseRow::Reaped
    }

    /// Delete lease rows that belong to tenants outside the shard's range,
    /// then drop their index entries. An entry that has moved since the pass
    /// saw it belongs to a renewal that may have written the row again, and
    /// stays.
    async fn delete_defunct_leases(&self, defunct: Vec<DefunctLease>) {
        if defunct.is_empty() {
            return;
        }
        let mut batch = WriteBatch::new();
        for lease in &defunct {
            batch.delete(&lease.key);
        }
        if let Err(e) = self.db.write(batch).await {
            debug!(error = %e, count = defunct.len(), "failed to delete defunct leases");
            return;
        }
        for (task_id, expiry_ms) in defunct.iter().filter_map(|lease| lease.entry.as_ref()) {
            self.leases.release(task_id, *expiry_ms);
        }
        debug!(
            count = defunct.len(),
            "deleted defunct leases outside shard range"
        );
    }

    /// Handle expiry of a RefreshFloatingLimit task lease.
    /// Resets the floating limit state so a new refresh can be scheduled on the next enqueue/dequeue.
    async fn reap_expired_refresh_task(
        &self,
        tenant: &str,
        task_id: &str,
        queue_key: &str,
        decoded: &crate::codec::DecodedLease,
    ) -> Result<(), JobStoreShardError> {
        let now_ms = now_epoch_ms();
        let lease_key = leased_task_key(task_id);
        let state_key = floating_limit_state_key(tenant, queue_key);

        // Load the floating limit state
        let maybe_state = self.db.get(&state_key).await?;
        let Some(raw) = maybe_state else {
            // State doesn't exist, just delete the orphaned lease
            tracing::warn!(
                tenant = %tenant,
                queue_key = %queue_key,
                task_id = %task_id,
                "refresh task lease expired but floating limit state not found, deleting orphaned lease"
            );
            let mut batch = WriteBatch::new();
            batch.delete(&lease_key);
            self.db.write(batch).await?;
            self.leases.release(task_id, decoded.expiry_ms());
            return Ok(());
        };

        let decoded_state = decode_floating_limit_state(raw)?;

        // Reset the state to allow a new refresh to be scheduled
        // We don't increment retry_count here - we rely on the normal periodic refresh mechanism
        let new_state = FloatingLimitState {
            refresh_task_scheduled: false,
            refresh_scheduled_at_ms: None,
            stale_reset_count: 0,
            ..decoded_state.to_owned()
        };

        let mut batch = WriteBatch::new();
        let state_value = encode_floating_limit_state(&new_state);
        batch.put(&state_key, &state_value);
        batch.delete(&lease_key);

        self.db.write(batch).await?;
        self.leases.release(task_id, decoded.expiry_ms());

        tracing::error!(
            tenant = %tenant,
            queue_key = %queue_key,
            task_id = %task_id,
            worker_id = %decoded.worker_id(),
            expiry_ms = decoded.expiry_ms(),
            now_ms = now_ms,
            "floating limit refresh task lease expired, reset state to allow re-scheduling"
        );

        Ok(())
    }

    /// Defensive cleanup: scan tenant-scoped concurrency holders and delete any
    /// rows attributed to the given `task_id`, releasing the in-memory slot for
    /// each. Used as a self-healing path when a worker reports outcome for a
    /// task whose lease has already been reaped — if the reaper somehow failed
    /// to release the holder atomically, this brings the system back to a
    /// consistent state.
    ///
    /// Returns the number of holder rows deleted. Idempotent: zero deletions on
    /// repeated calls.
    pub async fn purge_orphaned_holders_for_task(
        &self,
        tenant: &str,
        task_id: &str,
    ) -> Result<usize, JobStoreShardError> {
        let start = concurrency_holders_tenant_prefix(tenant);
        let end = end_bound(&start);
        let mut iter = self
            .db
            .scan_with_options::<Vec<u8>, _>(start..end, &crate::scan_options())
            .await?;

        let mut to_delete: Vec<(Vec<u8>, String)> = Vec::new();
        while let Some(kv) = iter.next().await? {
            let Some(parsed) = parse_concurrency_holder_key(&kv.key) else {
                continue;
            };
            if parsed.task_id == task_id {
                to_delete.push((kv.key.to_vec(), parsed.queue));
            }
        }

        if to_delete.is_empty() {
            return Ok(0);
        }

        let mut batch = WriteBatch::new();
        for (key, _) in &to_delete {
            batch.delete(key);
        }
        self.db
            .write_with_options(
                batch,
                &WriteOptions {
                    await_durable: true,
                    ..Default::default()
                },
            )
            .await?;

        // Post-commit: drop the in-memory reservation and wake the grant scanner
        // so a queued requester can be admitted in place of the orphan.
        for (_, queue) in &to_delete {
            self.concurrency
                .counts()
                .atomic_release(tenant, queue, task_id);
            self.concurrency.request_grant(tenant, queue);
            tracing::warn!(
                tenant = %tenant,
                queue = %queue,
                task_id = %task_id,
                "purged orphaned concurrency holder during late report_outcome cleanup"
            );
        }

        Ok(to_delete.len())
    }

    /// Whether `task_id` holds a lease whose `expiry_ms` is still in the
    /// future at `now_ms`. An expired row awaiting the reaper counts as
    /// absent, so a stranded lease cannot shadow a leaked holder.
    pub async fn has_unexpired_lease(
        &self,
        task_id: &str,
        now_ms: i64,
    ) -> Result<bool, JobStoreShardError> {
        let Some(raw) = self.db.get(&leased_task_key(task_id)).await? else {
            return Ok(false);
        };
        Ok(decode_lease(raw)?.expiry_ms() > now_ms)
    }

    /// Delete the durable rows of known-orphan holders and release their
    /// in-memory reservations so waiting requesters can be admitted.
    ///
    /// Order matters. Each affected `(tenant, queue)` is hydrated first:
    /// `atomic_release` only mutates a hydrated entry, and a hydrate that
    /// raced the delete would merge a pre-delete snapshot back in as a ghost.
    /// Each holder key is then point-read so only rows that exist are
    /// deleted, counted, and released; the deletes go in one durable batch;
    /// and the in-memory release plus grant wake run only after that write
    /// lands, so a failed write leaves memory untouched for a later retry.
    ///
    /// Returns the holders whose rows were deleted. A holder whose row is
    /// already absent is skipped, so repeated calls purge nothing.
    pub async fn purge_orphan_holders(
        &self,
        holders: Vec<ParsedConcurrencyHolderKey>,
    ) -> Result<Vec<ParsedConcurrencyHolderKey>, JobStoreShardError> {
        let range = self.get_range();
        let mut hydrated: BTreeSet<(&str, &str)> = BTreeSet::new();
        for h in &holders {
            if hydrated.insert((&h.tenant, &h.queue)) {
                self.concurrency
                    .counts()
                    .ensure_hydrated(&self.db, &range, &h.tenant, &h.queue)
                    .await?;
            }
        }

        let mut present: Vec<ParsedConcurrencyHolderKey> = Vec::new();
        for h in holders {
            let key = concurrency_holder_key(&h.tenant, &h.queue, &h.task_id);
            if self.db.get(&key).await?.is_some() {
                present.push(h);
            }
        }
        if present.is_empty() {
            return Ok(present);
        }

        let mut batch = WriteBatch::new();
        for h in &present {
            batch.delete(concurrency_holder_key(&h.tenant, &h.queue, &h.task_id));
        }
        self.db
            .write_with_options(
                batch,
                &WriteOptions {
                    await_durable: true,
                    ..Default::default()
                },
            )
            .await?;

        for h in &present {
            self.concurrency
                .counts()
                .atomic_release(&h.tenant, &h.queue, &h.task_id);
            self.concurrency.request_grant(&h.tenant, &h.queue);
        }
        Ok(present)
    }

    /// Re-put all KV records associated with a job that has reached a terminal
    /// status, applying a SlateDB row TTL of `expire_ts` (epoch ms) so the
    /// rows are dropped during compaction once they age past `expire_ts`.
    ///
    /// Records covered:
    ///   - `JOB_INFO`            (read existing bytes, re-put with TTL)
    ///   - `IDX_METADATA`        (one entry per metadata pair on the job)
    ///   - `IDX_ENQUEUE_TIME`    (the job's listing entry, keyed by its enqueue time)
    ///   - `ATTEMPT`             (each existing attempt row, read as
    ///     [`Self::read_attempt_rows`] describes for `highest_attempt`)
    ///   - `JOB_CANCELLED`       (re-put with TTL if present)
    ///
    /// `JOB_STATUS`, `IDX_STATUS_TIME`, and `IDX_STATUS_ENQUEUE_TIME` are written
    /// with TTL by the caller via `set_job_status_with_index_opts`, so they are
    /// intentionally not handled here.
    ///
    /// `highest_attempt` is the highest attempt number whose row the helper
    /// should re-put, when the caller knows it: the job's
    /// [`JobStatus::highest_attempt`], or one below an attempt whose row the
    /// caller writes itself. With `None` the helper scans the job's attempt
    /// prefix.
    ///
    /// All reads go through `writer` so that when the caller uses a
    /// `TxnWriter`, the JOB_INFO / ATTEMPT / JOB_CANCELLED reads are tracked
    /// in the transaction's SSI read set. A concurrent writer that mutates
    /// any of those keys between this helper and the caller's commit will
    /// trip a read-write (or, on the scan path, phantom-read) conflict, so
    /// the re-put cannot silently clobber a concurrent write with stale
    /// bytes. A new attempt row can only be added by a writer that also
    /// rewrites the job's status record, which every transactional caller
    /// has read.
    ///
    /// The attempt read returns the *committed* (pre-batch) attempt rows. If
    /// it covers an attempt the caller is finishing, that row comes back with
    /// its old Running value, so the caller MUST put the new terminal ATTEMPT
    /// row **after** invoking this helper. `WriteBatch` is last-write-wins
    /// per key, and putting the new row earlier would be silently clobbered
    /// when the helper re-puts the old Running value with TTL.
    ///
    /// `job_enqueue_time_ms` is the job's enqueue time when the caller knows
    /// it from the lease it is completing; with it the `JOB_INFO` bytes are
    /// read from the job's drain row. Transactional callers pass `None`, so
    /// the read they track is the row under the job id.
    pub(crate) async fn expire_terminal_job_records<W: WriteBatcher>(
        &self,
        writer: &mut W,
        tenant: &str,
        job_id: &str,
        expire_ts: i64,
        highest_attempt: Option<u32>,
        job_enqueue_time_ms: Option<i64>,
    ) -> Result<(), JobStoreShardError> {
        let info_key = job_info_key(tenant, job_id);
        let info_raw = self
            .get_drain_first(
                writer,
                DrainRow::Info,
                self.concurrency
                    .drain_rows()
                    .info_key(tenant, job_id, job_enqueue_time_ms),
                &info_key,
            )
            .await?;
        if let Some(info_raw) = info_raw {
            let view = JobView::new(info_raw.clone())?;
            writer.put_with_expire(&info_key, info_raw, expire_ts)?;
            let metadata_value = MetadataIndexValue::new(view.enqueue_time_ms()).encode();
            for (mk, mv) in &view.metadata() {
                let mkey = idx_metadata_key(tenant, mk, mv, job_id);
                writer.put_with_expire(&mkey, &metadata_value, expire_ts)?;
            }
            let entry_key = idx_enqueue_time_key(tenant, view.enqueue_time_ms(), job_id);
            writer.put_with_expire(&entry_key, [], expire_ts)?;
        }

        for (key, value) in self
            .read_attempt_rows(writer, tenant, job_id, highest_attempt)
            .await?
        {
            writer.put_with_expire(&key, &value, expire_ts)?;
        }

        let cancelled_key = job_cancelled_key(tenant, job_id);
        if let Some(cancelled_raw) = writer.get(&cancelled_key).await? {
            writer.put_with_expire(&cancelled_key, cancelled_raw, expire_ts)?;
        }

        Ok(())
    }

    /// Counterpart to [`Self::expire_terminal_job_records`] for a job leaving
    /// a terminal status: re-put `JOB_INFO`, its `IDX_METADATA` rows, its
    /// `ATTEMPT` rows, and its `IDX_ENQUEUE_TIME` entry with no row TTL, so a
    /// job that is live again does not lose its metadata, attempt history, or
    /// listing entry when the old terminal retention elapses.
    ///
    /// `JOB_CANCELLED` is deliberately not revived: the caller deletes it in
    /// the same transaction, and the write set is last-write-wins per key.
    ///
    /// `highest_attempt` is the job's [`JobStatus::highest_attempt`]; with
    /// `None` the helper scans the job's attempt prefix.
    ///
    /// Returns the job's decoded `JOB_INFO` and its highest attempt number,
    /// or `JobNotFound` when the `JOB_INFO` is absent.
    pub(crate) async fn revive_terminal_job_records<W: WriteBatcher>(
        &self,
        writer: &mut W,
        tenant: &str,
        job_id: &str,
        highest_attempt: Option<u32>,
    ) -> Result<RevivedJob, JobStoreShardError> {
        let info_key = job_info_key(tenant, job_id);
        let Some(info_raw) = writer.get(&info_key).await? else {
            return Err(JobStoreShardError::JobNotFound(job_id.to_string()));
        };
        let view = JobView::new(info_raw.clone())?;
        // The job is live again, so it has a drain info row again.
        if self.concurrency.drain_rows().writes() == DrainRowWrites::Maintain {
            writer.put(
                drain_info_key(tenant, view.enqueue_time_ms(), job_id),
                &info_raw,
            )?;
        }
        writer.put(&info_key, info_raw)?;
        let metadata_value = MetadataIndexValue::new(view.enqueue_time_ms()).encode();
        for (mk, mv) in &view.metadata() {
            writer.put(idx_metadata_key(tenant, mk, mv, job_id), &metadata_value)?;
        }
        writer.put(
            idx_enqueue_time_key(tenant, view.enqueue_time_ms(), job_id),
            [],
        )?;

        let mut highest_row = 0;
        for (key, value) in self
            .read_attempt_rows(writer, tenant, job_id, highest_attempt)
            .await?
        {
            if let Some(parsed) = parse_attempt_key(&key) {
                highest_row = highest_row.max(parsed.attempt);
            }
            writer.put(&key, &value)?;
        }

        Ok(RevivedJob {
            view,
            highest_attempt: highest_attempt.unwrap_or(highest_row),
        })
    }
}
