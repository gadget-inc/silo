//! Post-split cleanup operations for JobStoreShard.
//!
//! After a shard split, child shards contain defunct data (keys outside their tenant range).
//! This module provides methods to:
//! - Delete keys that don't belong in this shard's range
//! - Run compaction to reclaim storage space from deleted keys
//! - Track cleanup progress and status for crash recovery

use crate::coordination::SplitCleanupStatus;
use crate::job_store_shard::helpers::{DbWriteBatcher, decode_job_status_owned};
use crate::keys::{
    self, end_bound, parse_attempt_key, parse_concurrency_holder_key,
    parse_concurrency_request_key, parse_concurrency_requester_counter_key, parse_drain_row_key,
    parse_enqueue_time_index_key, parse_floating_limit_key, parse_job_cancelled_key,
    parse_job_info_key, parse_job_status_key, parse_metadata_index_key, parse_moved_start_key,
    parse_refresh_task_key, parse_status_enqueue_time_index_key, parse_status_time_index_key,
    parse_tenant_status_counter_key, tasks_prefix,
};
use crate::shard_range::ShardRange;
use slatedb::WriteBatch;
use tracing::{debug, info};

use crate::job_store_shard::{JobStoreShard, JobStoreShardError};

/// Progress tracking for cleanup operation.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, Default)]
pub struct CleanupProgress {
    /// Last key processed (for resumption after crash) - stored as hex for binary keys
    pub last_key: Option<String>,
    /// Number of keys deleted so far
    pub keys_deleted: u64,
    /// Number of keys scanned so far
    pub keys_scanned: u64,
    /// Whether cleanup is complete
    pub complete: bool,
}

/// Result of a cleanup operation.
#[derive(Debug, Clone)]
pub struct CleanupResult {
    /// Number of keys deleted
    pub keys_deleted: u64,
    /// Number of keys scanned
    pub keys_scanned: u64,
    /// Whether cleanup completed fully
    pub complete: bool,
    /// Whether cleanup was cancelled (shard closing)
    pub cancelled: bool,
}

use crate::keys::prefix;

/// Tenant extractor: given a key and value, returns the tenant string if extractable.
type TenantExtractor = Box<dyn Fn(&[u8], &[u8]) -> Option<String> + Send + Sync>;

impl JobStoreShard {
    /// Check if cleanup has been cancelled and return a result if so.
    /// Returns `Some(CleanupResult)` if cancelled, `None` otherwise.
    fn cancelled_result(&self, progress: &CleanupProgress) -> Option<CleanupResult> {
        if self.cancellation.is_cancelled() {
            info!(
                shard = %self.name,
                keys_deleted = progress.keys_deleted,
                keys_scanned = progress.keys_scanned,
                "cleanup cancelled"
            );
            Some(CleanupResult {
                keys_deleted: progress.keys_deleted,
                keys_scanned: progress.keys_scanned,
                complete: false,
                cancelled: true,
            })
        } else {
            None
        }
    }

    /// Delete keys outside this shard's tenant range.
    ///
    /// After a split, child shards contain data from the parent shard that may not belong to them
    /// based on their tenant range. This method scans all keys and deletes those with tenant_ids
    /// outside the shard's range.
    ///
    /// This method respects the shard's cancellation token. If the shard is being closed,
    /// cleanup will stop gracefully at the next batch boundary, saving progress for later resumption.
    pub async fn after_split_cleanup_defunct_data(
        &self,
        range: &ShardRange,
        batch_size: usize,
    ) -> Result<CleanupResult, JobStoreShardError> {
        // Load existing progress or start fresh
        let mut progress = self.load_split_cleanup_progress().await?;

        if progress.complete {
            info!(
                shard = %self.name,
                keys_deleted = progress.keys_deleted,
                "cleanup already complete, skipping"
            );
            return Ok(CleanupResult {
                keys_deleted: progress.keys_deleted,
                keys_scanned: progress.keys_scanned,
                complete: true,
                cancelled: false,
            });
        }

        // Check for cancellation before starting
        if let Some(result) = self.cancelled_result(&progress) {
            return Ok(result);
        }

        // Update status to CleanupRunning when starting
        self.set_cleanup_status(SplitCleanupStatus::CleanupRunning)
            .await?;

        info!(
            shard = %self.name,
            range = %range,
            resuming_from = ?progress.last_key,
            "starting defunct data cleanup"
        );

        // Process each key family, extracting tenant from key or value as appropriate.
        // Key-only families use |key, _| closures; value-based families (tasks, leases) decode the value.
        let key_families: Vec<(Vec<u8>, TenantExtractor)> = vec![
            // Job info keys (0x01)
            (
                vec![prefix::JOB_INFO],
                Box::new(|key, _| parse_job_info_key(key).map(|p| p.tenant)),
            ),
            // Job status keys (0x02)
            (
                vec![prefix::JOB_STATUS],
                Box::new(|key, _| parse_job_status_key(key).map(|p| p.tenant)),
            ),
            // Status/time index keys (0x03)
            (
                vec![prefix::IDX_STATUS_TIME],
                Box::new(|key, _| parse_status_time_index_key(key).map(|p| p.tenant)),
            ),
            // Metadata index keys (0x04)
            (
                vec![prefix::IDX_METADATA],
                Box::new(|key, _| parse_metadata_index_key(key).map(|p| p.tenant)),
            ),
            // Attempt keys (0x07)
            (
                vec![prefix::ATTEMPT],
                Box::new(|key, _| parse_attempt_key(key).map(|p| p.tenant)),
            ),
            // Concurrency request keys (0x08)
            (
                vec![prefix::CONCURRENCY_REQUEST],
                Box::new(|key, _| parse_concurrency_request_key(key).map(|p| p.tenant)),
            ),
            // Concurrency holder keys (0x09)
            (
                vec![prefix::CONCURRENCY_HOLDER],
                Box::new(|key, _| parse_concurrency_holder_key(key).map(|p| p.tenant)),
            ),
            // Job cancelled keys (0x0A)
            (
                vec![prefix::JOB_CANCELLED],
                Box::new(|key, _| parse_job_cancelled_key(key).map(|p| p.tenant)),
            ),
            // Floating limit keys (0x0B)
            (
                vec![prefix::FLOATING_LIMIT],
                Box::new(|key, _| parse_floating_limit_key(key).map(|p| p.tenant)),
            ),
            // Refresh index keys (0x0C)
            (
                vec![prefix::REFRESH_TASK],
                Box::new(|key, _| parse_refresh_task_key(key).map(|p| p.tenant)),
            ),
            // Enqueue-time index keys (0x0D)
            (
                vec![prefix::IDX_ENQUEUE_TIME],
                Box::new(|key, _| parse_enqueue_time_index_key(key).map(|p| p.tenant)),
            ),
            // Status-segmented enqueue-time index keys (0x0E)
            (
                vec![prefix::IDX_STATUS_ENQUEUE_TIME],
                Box::new(|key, _| parse_status_enqueue_time_index_key(key).map(|p| p.tenant)),
            ),
            // Moved-start list keys (0x0F)
            (
                vec![prefix::IDX_MOVED_START],
                Box::new(|key, _| parse_moved_start_key(key).map(|p| p.tenant)),
            ),
            // Drain status rows (0x10)
            (
                vec![prefix::DRAIN_STATUS],
                Box::new(|key, _| parse_drain_row_key(prefix::DRAIN_STATUS, key).map(|p| p.tenant)),
            ),
            // Drain info rows (0x11)
            (
                vec![prefix::DRAIN_INFO],
                Box::new(|key, _| parse_drain_row_key(prefix::DRAIN_INFO, key).map(|p| p.tenant)),
            ),
            // Concurrency requester counter keys (0xF7)
            (
                vec![prefix::COUNTER_CONCURRENCY_REQUESTERS],
                Box::new(|key, _| parse_concurrency_requester_counter_key(key).map(|p| p.tenant)),
            ),
            // Tenant status counter keys (0xF8)
            (
                vec![prefix::COUNTER_TENANT_STATUS],
                Box::new(|key, _| parse_tenant_status_counter_key(key).map(|p| p.tenant)),
            ),
            // Task keys - tenant is in the value, not the key
            (
                tasks_prefix(),
                Box::new(|_, value| {
                    crate::codec::decode_task_validated(bytes::Bytes::copy_from_slice(value))
                        .ok()
                        .map(|d| d.tenant().to_string())
                }),
            ),
            // Lease keys - tenant is in the encoded lease value
            (
                vec![prefix::LEASE],
                Box::new(|_, value| {
                    crate::codec::decode_lease(bytes::Bytes::copy_from_slice(value))
                        .ok()
                        .map(|lease| lease.tenant().to_string())
                }),
            ),
        ];

        for (start, extract_tenant) in key_families {
            progress = self
                .cleanup_keys_by_range(start, range, batch_size, progress, extract_tenant.as_ref())
                .await?;

            if let Some(result) = self.cancelled_result(&progress) {
                return Ok(result);
            }
        }

        // Mark cleanup as complete
        progress.complete = true;
        self.save_split_cleanup_progress(&progress).await?;

        // Update status to CleanupDone and record completion timestamp
        self.set_cleanup_status(SplitCleanupStatus::CleanupDone)
            .await?;
        self.set_cleanup_completed_at_ms().await?;

        info!(
            shard = %self.name,
            keys_deleted = progress.keys_deleted,
            keys_scanned = progress.keys_scanned,
            "defunct data cleanup complete"
        );

        Ok(CleanupResult {
            keys_deleted: progress.keys_deleted,
            keys_scanned: progress.keys_scanned,
            complete: true,
            cancelled: false,
        })
    }

    /// Cleanup keys within a scan range, deleting those whose tenant is outside the shard's range.
    ///
    /// The `extract_tenant` closure receives both key and value bytes, allowing it to
    /// extract the tenant from whichever is appropriate (key for most prefixes, value for
    /// tasks and leases).
    async fn cleanup_keys_by_range<F>(
        &self,
        start: Vec<u8>,
        range: &ShardRange,
        batch_size: usize,
        mut progress: CleanupProgress,
        extract_tenant: F,
    ) -> Result<CleanupProgress, JobStoreShardError>
    where
        F: Fn(&[u8], &[u8]) -> Option<String>,
    {
        let end = end_bound(&start);
        let decrements_total_jobs = start.as_slice() == [prefix::JOB_INFO];
        let decrements_completed_jobs = start.as_slice() == [prefix::JOB_STATUS];

        let mut batch = WriteBatch::new();
        let mut batch_count = 0;

        let mut iter = self.db.scan::<Vec<u8>, _>(start..end).await?;

        while let Some(kv) = iter.next().await? {
            progress.keys_scanned += 1;

            if let Some(tenant) = extract_tenant(&kv.key, &kv.value)
                && !range.contains_tenant(&tenant)
            {
                batch.delete(&kv.key);

                if decrements_total_jobs || decrements_completed_jobs {
                    let mut writer = DbWriteBatcher::new(&self.db, &mut batch);

                    if decrements_total_jobs {
                        self.decrement_total_jobs_counter(&mut writer)?;
                    }

                    if decrements_completed_jobs {
                        match decode_job_status_owned(&kv.value) {
                            Ok(status) if status.is_terminal() => {
                                self.decrement_completed_jobs_counter(&mut writer)?;
                            }
                            Ok(_) => {}
                            Err(e) => {
                                tracing::warn!(
                                    shard = %self.name,
                                    key = %hex::encode(&kv.key),
                                    error = %e,
                                    "cleanup: failed to decode job status for counter adjustment"
                                );
                            }
                        }
                    }
                }

                batch_count += 1;
                progress.keys_deleted += 1;
            }

            progress.last_key = Some(hex::encode(&kv.key));

            if batch_count >= batch_size {
                self.db.write(batch).await?;
                self.save_split_cleanup_progress(&progress).await?;
                batch = WriteBatch::new();
                batch_count = 0;

                debug!(
                    shard = %self.name,
                    keys_scanned = progress.keys_scanned,
                    keys_deleted = progress.keys_deleted,
                    "cleanup progress checkpoint"
                );
            }
        }

        if batch_count > 0 {
            self.db.write(batch).await?;
            self.save_split_cleanup_progress(&progress).await?;
        }

        Ok(progress)
    }

    /// Load cleanup progress from the database.
    async fn load_split_cleanup_progress(&self) -> Result<CleanupProgress, JobStoreShardError> {
        match self.db.get(&keys::cleanup_progress_key()).await? {
            Some(data) => {
                let progress: CleanupProgress = serde_json::from_slice(&data)?;
                Ok(progress)
            }
            None => Ok(CleanupProgress::default()),
        }
    }

    /// Save cleanup progress to the database for crash recovery.
    async fn save_split_cleanup_progress(
        &self,
        progress: &CleanupProgress,
    ) -> Result<(), JobStoreShardError> {
        let data = serde_json::to_vec(progress)?;
        self.db.put(&keys::cleanup_progress_key(), &data).await?;
        Ok(())
    }

    /// Clear cleanup progress markers (called after compaction completes).
    pub async fn clear_cleanup_progress(&self) -> Result<(), JobStoreShardError> {
        let mut batch = WriteBatch::new();
        batch.delete(keys::cleanup_progress_key());
        batch.delete(keys::cleanup_complete_key());
        self.db.write(batch).await?;
        Ok(())
    }

    /// Run full compaction on the shard.
    ///
    /// After cleanup deletes defunct keys, this method triggers a full
    /// compaction to reclaim storage space from the deleted data.
    ///
    /// This uses SlateDB's Admin API to request a full compaction that merges
    /// the sorted runs down into the base run, removing tombstones. See
    /// [`Self::submit_full_compaction`] for exactly which runs are merged.
    pub async fn run_full_compaction(&self) -> Result<(), JobStoreShardError> {
        info!(shard = %self.name, "starting full compaction");

        // Flush memtable to SSTs first so all data is on disk
        self.db
            .flush_with_options(slatedb::config::FlushOptions {
                flush_type: slatedb::config::FlushType::MemTable,
            })
            .await?;

        self.submit_full_compaction().await?;

        info!(shard = %self.name, "full compaction submitted");

        // Clear cleanup progress markers since we're done
        self.clear_cleanup_progress().await?;

        // Set status to CompactionDone - cleanup is fully complete
        self.set_cleanup_status(SplitCleanupStatus::CompactionDone)
            .await?;

        Ok(())
    }

    /// Submit a full compaction via the SlateDB Admin API.
    ///
    /// Reads the current manifest and submits a compaction spec that merges the
    /// sorted runs down into the base (lowest-id) run, dropping tombstones. The
    /// background compactor executes this asynchronously.
    ///
    /// We deliberately EXCLUDE all L0 SSTs and the topmost (highest-id) sorted
    /// run from the spec. The topmost run is SlateDB's target for L0→sorted-run
    /// compactions; by leaving the L0 SSTs and that run untouched, this full
    /// compaction does not tie up the L0 SSTs as sources and therefore does not
    /// block the background L0→SR compactions while it runs. See
    /// [`full_compaction_window`] for the exact `(sources, destination)` and the
    /// single-run special case.
    pub async fn submit_full_compaction(&self) -> Result<(), JobStoreShardError> {
        use slatedb::admin::AdminBuilder;
        use slatedb::compactor::{CompactionSpec, SourceId};

        let admin = AdminBuilder::new(self.db_path.as_str(), self.store.clone()).build();

        let state = admin.read_compactor_state_view().await.map_err(|e| {
            JobStoreShardError::Codec(format!("failed to read compactor state: {e}"))
        })?;

        // `compacted()` is descending by id; collect ids in that order so the
        // window builder produces a valid contiguous (descending) source slice.
        let manifest = state.manifest();
        let run_ids: Vec<u32> = manifest.compacted().iter().map(|sr| sr.id).collect();

        let Some((source_ids, destination)) = full_compaction_window(&run_ids) else {
            info!(shard = %self.name, "no sorted runs to compact");
            return Ok(());
        };

        let sources: Vec<SourceId> = source_ids.into_iter().map(SourceId::SortedRun).collect();
        let spec = CompactionSpec::new(sources, destination);

        admin
            .submit_compaction(spec)
            .await
            .map_err(|e| JobStoreShardError::Codec(format!("failed to submit compaction: {e}")))?;

        info!(shard = %self.name, "full compaction submitted to SlateDB");

        Ok(())
    }

    /// Check if this shard has pending cleanup work.
    ///
    /// Returns true if cleanup has been started but not completed.
    pub async fn has_pending_split_cleanup(&self) -> Result<bool, JobStoreShardError> {
        let progress = self.load_split_cleanup_progress().await?;
        // Has pending work if we've started (keys_scanned > 0) but not complete
        Ok(progress.keys_scanned > 0 && !progress.complete)
    }

    /// Check if cleanup is complete for this shard.
    pub async fn is_split_cleanup_complete(&self) -> Result<bool, JobStoreShardError> {
        let progress = self.load_split_cleanup_progress().await?;
        Ok(progress.complete)
    }

    /// Get the cleanup status stored in this shard's database, distinguishing
    /// an absent status key (`None`) from a present one.
    ///
    /// This is the authoritative source of truth for the shard's cleanup state.
    /// The key is absent for shards that never had a status written (e.g.,
    /// shards that were not created by a split).
    pub async fn get_cleanup_status_raw(
        &self,
    ) -> Result<Option<SplitCleanupStatus>, JobStoreShardError> {
        match self.db.get(&keys::cleanup_status_key()).await? {
            Some(data) => {
                let status: SplitCleanupStatus = serde_json::from_slice(&data)?;
                Ok(Some(status))
            }
            None => Ok(None),
        }
    }

    /// Get the cleanup status stored in this shard's database, defaulting an
    /// absent status key to `CompactionDone` ("nothing to do").
    pub async fn get_cleanup_status(&self) -> Result<SplitCleanupStatus, JobStoreShardError> {
        Ok(self
            .get_cleanup_status_raw()
            .await?
            .unwrap_or(SplitCleanupStatus::CompactionDone))
    }

    /// [SILO-COORD-INV-8] Set the cleanup status in this shard's database.
    ///
    /// This updates the authoritative cleanup status for this shard.
    /// Status can only progress forward: Pending -> Running -> Done -> CompactionDone.
    /// A write into a shard with no status key is a valid first transition.
    /// Attempting to set a status that would regress from a present status is
    /// logged as a warning but allowed (for crash recovery scenarios where we
    /// may re-process).
    pub async fn set_cleanup_status(
        &self,
        status: SplitCleanupStatus,
    ) -> Result<(), JobStoreShardError> {
        // Check current status to validate forward progression
        if let Some(current) = self.get_cleanup_status_raw().await?
            && !current.can_transition_to(status)
        {
            tracing::warn!(
                shard = %self.name,
                current = %current,
                new = %status,
                "cleanup status regression detected (allowing for crash recovery)"
            );
        }

        let data = serde_json::to_vec(&status)?;
        self.db.put(&keys::cleanup_status_key(), &data).await?;
        Ok(())
    }

    /// Initialize split-cleanup metadata for a freshly cloned child shard.
    ///
    /// A clone is byte-for-byte, so a child inherits whichever cleanup keys
    /// its parent carried; an inherited terminal status -- or the `complete`
    /// flag inside inherited progress, which is what the cleanup loop
    /// consults -- would short-circuit the child's own cleanup as "already
    /// complete". This reset unconditionally overwrites the status to
    /// `CleanupPending` (bypassing the forward-transition check; it runs only
    /// pre-commit on a freshly cloned database the initiator exclusively
    /// holds) and clears the progress, legacy complete-marker, and completion
    /// timestamp keys.
    ///
    /// The explicit MemTable-type flush makes the write durable in shared
    /// storage on the paths a clean close's built-in flush does not cover
    /// (failed-state close, crash between write and close). The plain
    /// `flush()` call would select a WAL flush when a WAL store is
    /// configured -- with a node-local WAL that leaves the write invisible
    /// to whichever node later acquires the child.
    pub(crate) async fn initialize_split_cleanup_metadata(&self) -> Result<(), JobStoreShardError> {
        let status_data = serde_json::to_vec(&SplitCleanupStatus::CleanupPending)?;
        let mut batch = WriteBatch::new();
        batch.put(keys::cleanup_status_key(), &status_data);
        batch.delete(keys::cleanup_progress_key());
        batch.delete(keys::cleanup_complete_key());
        batch.delete(keys::cleanup_completed_at_key());
        self.db.write(batch).await?;
        self.db
            .flush_with_options(slatedb::config::FlushOptions {
                flush_type: slatedb::config::FlushType::MemTable,
            })
            .await?;
        Ok(())
    }

    /// Get the timestamp (ms) when this shard was first created/initialized.
    /// Returns None if not set (e.g., older shards without this metadata).
    pub async fn get_created_at_ms(&self) -> Result<Option<i64>, JobStoreShardError> {
        match self.db.get(&keys::shard_created_at_key()).await? {
            Some(data) => {
                let ts: i64 = serde_json::from_slice(&data)?;
                Ok(Some(ts))
            }
            None => Ok(None),
        }
    }

    /// Set the shard creation timestamp. Only sets it if not already set.
    /// This should be called when the shard is first opened/created.
    pub async fn set_created_at_ms_if_unset(&self) -> Result<(), JobStoreShardError> {
        // Check if already set
        if self.db.get(&keys::shard_created_at_key()).await?.is_some() {
            return Ok(());
        }

        let now_ms = crate::job_store_shard::helpers::now_epoch_ms();

        let data = serde_json::to_vec(&now_ms)?;
        self.db.put(&keys::shard_created_at_key(), &data).await?;
        Ok(())
    }

    /// Get the timestamp (ms) when cleanup completed for this shard.
    /// Returns None if cleanup hasn't completed or this isn't a split child.
    pub async fn get_cleanup_completed_at_ms(&self) -> Result<Option<i64>, JobStoreShardError> {
        match self.db.get(&keys::cleanup_completed_at_key()).await? {
            Some(data) => {
                let ts: i64 = serde_json::from_slice(&data)?;
                Ok(Some(ts))
            }
            None => Ok(None),
        }
    }

    /// Set the cleanup completion timestamp to now.
    /// Called when cleanup finishes successfully.
    pub async fn set_cleanup_completed_at_ms(&self) -> Result<(), JobStoreShardError> {
        let now_ms = crate::job_store_shard::helpers::now_epoch_ms();

        let data = serde_json::to_vec(&now_ms)?;
        self.db
            .put(&keys::cleanup_completed_at_key(), &data)
            .await?;
        Ok(())
    }

    /// Check if this shard needs cleanup and spawn a background task if so.
    ///
    /// This should be called after acquiring a shard that might be a split child
    /// or was re-acquired after a crash during cleanup. The cleanup task runs
    /// in the background and respects the shard's cancellation token.
    ///
    /// # Arguments
    /// * `range` - The tenant range for this shard (used for cleanup filtering)
    /// * `parent_shard_id` - The parent recorded in this shard's map entry, if
    ///   any. Consulted only when the database has no status key, as a
    ///   backfill hint for split children stranded without one.
    ///
    /// Returns the spawned task's handle. Dropping it detaches the task;
    /// tests await it to observe the decision deterministically.
    pub fn maybe_spawn_background_cleanup(
        self: &std::sync::Arc<Self>,
        range: ShardRange,
        parent_shard_id: Option<crate::shard_range::ShardId>,
    ) -> tokio::task::JoinHandle<()> {
        let shard = std::sync::Arc::clone(self);
        let shard_name = self.name.clone();

        tokio::spawn(async move {
            // Check if cleanup is needed
            let status = match shard.get_cleanup_status_raw().await {
                Ok(s) => s,
                Err(e) => {
                    tracing::error!(
                        shard = %shard_name,
                        error = %e,
                        "failed to check cleanup status"
                    );
                    return;
                }
            };

            let status = match status {
                Some(status) => status,
                // No status key: consult the shard map's parent record. A
                // split child with no status was stranded by an initiator
                // that never wrote one -- backfill it so its cleanup runs.
                None => {
                    let Some(parent_shard_id) = parent_shard_id else {
                        tracing::debug!(
                            shard = %shard_name,
                            "no cleanup status and no parent recorded; original shard needs no cleanup"
                        );
                        return;
                    };
                    let completed_at = match shard.get_cleanup_completed_at_ms().await {
                        Ok(v) => v,
                        Err(e) => {
                            tracing::error!(
                                shard = %shard_name,
                                error = %e,
                                "failed to check cleanup completion timestamp"
                            );
                            return;
                        }
                    };
                    if completed_at.is_some() {
                        info!(
                            shard = %shard_name,
                            parent_shard_id = %parent_shard_id,
                            "split child has no cleanup status but cleanup already completed; skipping"
                        );
                        return;
                    }
                    info!(
                        shard = %shard_name,
                        parent_shard_id = %parent_shard_id,
                        "backfilling cleanup status for stranded split child"
                    );
                    // Full reset, not just a status write: the stranded child
                    // may also have inherited its parent's progress record,
                    // whose `complete` flag would short-circuit the cleanup
                    // below as "already complete".
                    if let Err(e) = shard.initialize_split_cleanup_metadata().await {
                        tracing::error!(
                            shard = %shard_name,
                            error = %e,
                            "failed to backfill cleanup status"
                        );
                        return;
                    }
                    SplitCleanupStatus::CleanupPending
                }
            };

            // Only run cleanup if it's pending or was interrupted
            if !status.needs_work() {
                tracing::debug!(
                    shard = %shard_name,
                    status = %status,
                    "no cleanup work needed"
                );
                return;
            }

            info!(
                shard = %shard_name,
                status = %status,
                "starting background cleanup for re-acquired shard"
            );

            // Run cleanup
            match shard.after_split_cleanup_defunct_data(&range, 1000).await {
                Ok(result) => {
                    if result.cancelled {
                        info!(
                            shard = %shard_name,
                            keys_deleted = result.keys_deleted,
                            keys_scanned = result.keys_scanned,
                            "background cleanup cancelled (shard closing)"
                        );
                        return;
                    }

                    info!(
                        shard = %shard_name,
                        keys_deleted = result.keys_deleted,
                        keys_scanned = result.keys_scanned,
                        "background cleanup completed"
                    );

                    // Run compaction after cleanup completes
                    if let Err(e) = shard.run_full_compaction().await {
                        tracing::error!(
                            shard = %shard_name,
                            error = %e,
                            "failed to run compaction after cleanup"
                        );
                    }
                }
                Err(e) => {
                    tracing::error!(
                        shard = %shard_name,
                        error = %e,
                        "background cleanup failed"
                    );
                }
            }
        })
    }
}

/// Build `(sources, destination)` for a full compaction from sorted-run ids in
/// SlateDB's `compacted()` order (strictly DESCENDING by id).
///
/// L0 SSTs are intentionally excluded (callers never pass them) and so is the
/// topmost (index 0, highest-id) run — that run is SlateDB's target for L0→SR
/// compactions, so leaving the L0 SSTs and that run untouched means this spec
/// does not block the background L0→SR compactions while it runs. The remaining
/// runs are merged down into the base (lowest-id, last) run, where tombstones
/// are dropped.
///
/// The SlateDB compactor requires `sources` to be a contiguous window of the
/// logical order `[L0 newest→oldest, then SRs highest-id→lowest-id]` and
/// `destination` to be the lowest-id SR among the sources. `compacted()[1..]`
/// satisfies both (it is the descending-id suffix, and its last element is the
/// base run).
///
/// Returns `None` when there are no sorted runs (nothing to compact).
fn full_compaction_window(run_ids_desc: &[u32]) -> Option<(Vec<u32>, u32)> {
    match run_ids_desc {
        [] => None,
        // Exactly one run: it is both topmost and base. Compact it in place to
        // reclaim tombstone space — a valid length-1 window over the base run.
        // This briefly locks the L0-target run, but that is unavoidable with a
        // single run and self-resolves once a second run exists.
        [only] => Some((vec![*only], *only)),
        // >1 run: every run except the topmost; destination = base run
        // (last element = lowest id, since `compacted()` is descending).
        [_topmost, rest @ ..] => {
            let destination = *rest.last().expect("rest is non-empty when len > 1");
            Some((rest.to_vec(), destination))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::full_compaction_window;

    #[test]
    fn no_sorted_runs_is_noop() {
        assert_eq!(full_compaction_window(&[]), None);
    }

    #[test]
    fn single_run_compacts_in_place() {
        // The only run is both topmost and base: source == destination == itself.
        assert_eq!(full_compaction_window(&[5]), Some((vec![5], 5)));
    }

    #[test]
    fn excludes_topmost_and_targets_base() {
        // Topmost (id 9) excluded; sources keep descending order; destination is
        // the base (lowest id, 2).
        assert_eq!(
            full_compaction_window(&[9, 7, 4, 2]),
            Some((vec![7, 4, 2], 2))
        );
    }

    #[test]
    fn two_runs_base_is_source_and_destination() {
        // Topmost (id 9) excluded; the base run (id 4) is both the only source
        // and the destination.
        assert_eq!(full_compaction_window(&[9, 4]), Some((vec![4], 4)));
    }
}
