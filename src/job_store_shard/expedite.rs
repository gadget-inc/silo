//! Job expedite operations.
//!
//! Allows future-scheduled jobs to be expedited to run immediately,
//! skipping the scheduled start time or retry backoff delay.

use slatedb::IsolationLevel;

use crate::codec::{decode_task, decode_task_validated, encode_task_for_job};
use crate::fb::silo::fb;
use crate::job::JobStatusKind;
use crate::job_store_shard::helpers::{
    TxnWriter, decode_job_status_owned, find_task_by_identity, load_job_view, now_epoch_ms,
    retry_on_txn_conflict,
};
use crate::job_store_shard::{JobStoreShard, JobStoreShardError};
use crate::keys::{job_cancelled_key, job_status_key, task_key};
use crate::task::Task;

/// Error returned when a job cannot be expedited because it's not in an expeditable state.
#[derive(Debug, Clone)]
pub struct JobNotExpediteableError {
    pub job_id: String,
    pub status: JobStatusKind,
    pub reason: String,
}

impl std::fmt::Display for JobNotExpediteableError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "cannot expedite job {}: {} (status: {:?})",
            self.job_id, self.reason, self.status
        )
    }
}

impl std::error::Error for JobNotExpediteableError {}

impl JobStoreShard {
    /// Expedite a future-scheduled job to run immediately.
    ///
    /// Expedite semantics:
    /// - Moves a future-scheduled task (start_at_ms > now) to run now
    /// - Also works for mid-retry jobs waiting for backoff delay
    /// - Returns error for running, cancelled, or terminal jobs
    /// - Returns error if the task is already ready to run (in buffer) or running (has lease)
    ///
    /// Uses a transaction with optimistic concurrency control to detect if the job state changes during the expedite flow. Retries automatically on conflict.
    #[tracing::instrument(skip_all, fields(shard = %self.name))]
    pub async fn expedite_job(&self, tenant: &str, id: &str) -> Result<(), JobStoreShardError> {
        retry_on_txn_conflict("expedite_job", || self.expedite_job_inner(tenant, id)).await
    }

    /// Inner implementation of expedite_job that runs within a single transaction attempt.
    async fn expedite_job_inner(&self, tenant: &str, id: &str) -> Result<(), JobStoreShardError> {
        let now_ms = now_epoch_ms();

        // Start a transaction with SerializableSnapshot isolation for conflict detection
        let txn = self.db.begin(IsolationLevel::SerializableSnapshot).await?;

        // [SILO-EXP-1] Pre: job must exist
        let status_key = job_status_key(tenant, id);
        let maybe_status_raw = txn.get(&status_key).await?;
        let Some(status_raw) = maybe_status_raw else {
            return Err(JobStoreShardError::JobNotFound(id.to_string()));
        };

        let status = decode_job_status_owned(&status_raw)?;

        // [SILO-EXP-2] Pre: job must NOT be in a final state
        if status.kind.is_final() {
            return Err(JobStoreShardError::JobNotExpediteable(
                JobNotExpediteableError {
                    job_id: id.to_string(),
                    status: status.kind,
                    reason: "job is already in terminal state".to_string(),
                },
            ));
        }

        // [SILO-EXP-3] Pre: job must NOT be cancelled
        let cancelled_key = job_cancelled_key(tenant, id);
        if txn.get(&cancelled_key).await?.is_some() {
            return Err(JobStoreShardError::JobNotExpediteable(
                JobNotExpediteableError {
                    job_id: id.to_string(),
                    status: status.kind,
                    reason: "job is cancelled".to_string(),
                },
            ));
        }

        // [SILO-EXP-6] Pre: job has no active lease (not currently running)
        // If status is Running, there must be an active lease
        if status.kind == JobStatusKind::Running {
            return Err(JobStoreShardError::JobNotExpediteable(
                JobNotExpediteableError {
                    job_id: id.to_string(),
                    status: status.kind,
                    reason: "job is currently running".to_string(),
                },
            ));
        }

        // Load job info to get task_group and priority
        let job_view = load_job_view(&TxnWriter(&txn), tenant, id).await?;
        let priority = job_view.priority();
        let task_group = job_view.task_group().to_string();

        // [SILO-EXP-4] Pre: task exists in DB queue for this job
        // O(1) direct key lookup using stored attempt info from JobStatus
        let attempt_number = status.current_attempt.ok_or_else(|| {
            JobStoreShardError::JobNotExpediteable(JobNotExpediteableError {
                job_id: id.to_string(),
                status: status.kind,
                reason: "job has no pending task to expedite".to_string(),
            })
        })?;
        let start_time_ms = status.next_attempt_starts_after_ms.ok_or_else(|| {
            JobStoreShardError::JobNotExpediteable(JobNotExpediteableError {
                job_id: id.to_string(),
                status: status.kind,
                reason: "job has no pending task to expedite".to_string(),
            })
        })?;

        // Locate the pending task by identity (the trailing epoch_ms is
        // write-only, so we prefix-scan instead of reconstructing the exact key).
        let Some((old_task_key, task_raw)) = find_task_by_identity(
            &txn,
            &task_group,
            start_time_ms,
            priority,
            id,
            attempt_number,
        )
        .await?
        else {
            return Err(JobStoreShardError::JobNotExpediteable(
                JobNotExpediteableError {
                    job_id: id.to_string(),
                    status: status.kind,
                    reason: "job has no pending task to expedite".to_string(),
                },
            ));
        };
        let decoded = decode_task_validated(task_raw)?;

        // [SILO-EXP-5] Check if task is future-scheduled (timestamp > now)
        // If task timestamp <= now, it's already ready to run (may be in buffer)
        if start_time_ms <= now_ms {
            return Err(JobStoreShardError::JobNotExpediteable(
                JobNotExpediteableError {
                    job_id: id.to_string(),
                    status: status.kind,
                    reason: "task is already ready to run (not future-scheduled)".to_string(),
                },
            ));
        }

        // RefreshFloatingLimit tasks cannot be expedited (they're internal system tasks)
        if decoded.variant_type() == fb::TaskVariant::RefreshFloatingLimit {
            return Err(JobStoreShardError::JobNotExpediteable(
                JobNotExpediteableError {
                    job_id: id.to_string(),
                    status: status.kind,
                    reason: "cannot expedite internal refresh task".to_string(),
                },
            ));
        }

        // Delete the old task key
        txn.delete(&old_task_key)?;

        // Create new task key with current timestamp (epoch = write time).
        let new_task_key = task_key(&task_group, now_ms, priority, id, attempt_number, now_ms);
        let mut task = decode_task(decoded.as_bytes())?;
        if let Task::RequestTicket { start_time_ms, .. } = &mut task {
            // A ticket stores its start time in its value as well as its key.
            // One claimed while its queue is full becomes a request record at
            // the value's time, so that time moves with the key and the job
            // status: the grant scanner skips a request that starts after
            // now, and cancel and reimport look for it at the status's time.
            *start_time_ms = now_ms;
            txn.put(
                &new_task_key,
                encode_task_for_job(&task, decoded.job_enqueue_time_ms()),
            )?;
        } else {
            // No other task stores a start time: only the key changes.
            txn.put(&new_task_key, decoded.as_bytes())?;
        }

        // Update job status with new start time (keeping same attempt number)
        let new_status = crate::job::JobStatus::scheduled(now_ms, now_ms, attempt_number);
        let background_action_transition = self
            .set_job_status_with_index(
                &mut TxnWriter(&txn),
                tenant,
                id,
                new_status,
                Some(&job_view),
            )
            .await?;

        // Commit the transaction. The new task row becomes visible to broker
        // scans before the commit returns; tell the broker first so such a
        // scan buffers it.
        self.brokers.expect_task_written(&new_task_key);
        if let Err(e) = txn.commit().await {
            if let Some(transition) = &background_action_transition {
                self.rollback_background_action_metric_gauge_transition(transition);
            }
            return Err(e.into());
        }

        // Tell the broker about the row so it is read promptly
        self.brokers.notify_task_written(&new_task_key);

        Ok(())
    }
}
