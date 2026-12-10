//! The shard's side of drain rows (see [`crate::drain_rows`]): reads that
//! try a job's drain row before the row stored under its id, and the sweep
//! that makes a shard's drain rows readable.
//!
//! The sweep enumerates outside any transaction and writes each batch in a
//! serializable-snapshot transaction that re-reads the rows it depends on.
//! Progress is checkpointed after every batch and the sweep resumes from
//! there after a restart.

use std::sync::Arc;
use std::time::Duration;

use slatedb::IsolationLevel;
use slatedb::bytes::Bytes;
use tracing::{debug, error, info, warn};

use crate::drain_rows::{DrainReadSource, DrainRow};
use crate::job::{JobStatus, JobView};
use crate::job_store_shard::helpers::{
    WriteBatcher, decode_job_status_owned, retry_on_txn_conflict,
};
use crate::job_store_shard::{JobStoreShard, JobStoreShardError, shard_name_jitter_ms};
use crate::keys::{
    drain_info_key, drain_rows_backfill_progress_key, drain_rows_complete_key, drain_status_key,
    end_bound, job_info_key, job_status_key, parse_drain_row_key, parse_job_status_key, prefix,
};

impl JobStoreShard {
    /// Whether this shard's drain rows cover every non-terminal job and equal
    /// the rows stored under the job id, so the drain path reads them.
    pub fn drain_rows_readable(&self) -> bool {
        self.concurrency.drain_rows().readable()
    }

    fn record_drain_row_read(&self, row: DrainRow, source: DrainReadSource) {
        if let Some(ref m) = self.metrics {
            m.record_drain_row_read(&self.name, row, source);
        }
    }

    /// Read `key` through `reader`, preferring `drain_key` when it is given
    /// and holds a row.
    pub(crate) async fn get_drain_first<W: WriteBatcher>(
        &self,
        reader: &W,
        row: DrainRow,
        drain_key: Option<Vec<u8>>,
        key: &[u8],
    ) -> Result<Option<Bytes>, slatedb::Error> {
        let Some(drain_key) = drain_key else {
            return reader.get(key).await;
        };
        if let Some(raw) = reader.get(&drain_key).await? {
            self.record_drain_row_read(row, DrainReadSource::DrainRow);
            return Ok(Some(raw));
        }
        self.record_drain_row_read(row, DrainReadSource::JobId);
        reader.get(key).await
    }

    /// Read the status record that decides whether a chain row is current.
    ///
    /// The job's drain row is used only when `accept` says it leaves the
    /// chain row current. A missing drain row, or one that would have the
    /// caller drop the chain row, is settled by the row under the job id,
    /// so nothing is dropped on a drain row's say-so.
    pub(crate) async fn read_chain_status(
        &self,
        tenant: &str,
        job_id: &str,
        job_enqueue_time_ms: Option<i64>,
        accept: impl Fn(&JobStatus) -> bool,
    ) -> Result<Option<Bytes>, slatedb::Error> {
        let key = job_status_key(tenant, job_id);
        let Some(drain_key) =
            self.concurrency
                .drain_rows()
                .status_key(tenant, job_id, job_enqueue_time_ms)
        else {
            return self.db.get(&key).await;
        };
        if let Some(raw) = self.db.get(&drain_key).await?
            && decode_job_status_owned(&raw).is_ok_and(|status| accept(&status))
        {
            self.record_drain_row_read(DrainRow::Status, DrainReadSource::DrainRow);
            return Ok(Some(raw));
        }
        self.record_drain_row_read(DrainRow::Status, DrainReadSource::JobId);
        self.db.get(&key).await
    }

    /// Read a job's `JobInfo`, from its drain row when the rows are readable
    /// and the enqueue time is known, else from the row under its id.
    pub(crate) async fn read_job_info(
        &self,
        tenant: &str,
        job_id: &str,
        job_enqueue_time_ms: Option<i64>,
    ) -> Result<Option<Bytes>, slatedb::Error> {
        let key = job_info_key(tenant, job_id);
        let Some(drain_key) =
            self.concurrency
                .drain_rows()
                .info_key(tenant, job_id, job_enqueue_time_ms)
        else {
            return self.db.get(&key).await;
        };
        if let Some(raw) = self.db.get(&drain_key).await? {
            self.record_drain_row_read(DrainRow::Info, DrainReadSource::DrainRow);
            return Ok(Some(raw));
        }
        self.record_drain_row_read(DrainRow::Info, DrainReadSource::JobId);
        self.db.get(&key).await
    }
}

/// Upper bound on the deterministic delay before a shard's background sweep
/// starts, so shards opening together do not scan in lockstep.
const START_JITTER_MS: u64 = 1_000;

/// Longest pause between attempts when the background sweep fails with an
/// error other than a transaction conflict.
const MAX_RETRY_BACKOFF: Duration = Duration::from_secs(60);

/// Rows a batch may walk, as a multiple of its in-range batch size, before it
/// checkpoints even when most of them call for no write.
const WALK_MULTIPLIER: usize = 16;

/// The walk a checkpoint belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
enum SweepPass {
    /// Every in-range `JOB_STATUS` row: write the drain rows of each
    /// non-terminal job.
    #[default]
    Jobs,
    /// Every in-range drain status row: delete those no non-terminal job at
    /// that enqueue time backs.
    StatusOrphans,
    /// Every in-range drain info row: likewise.
    InfoOrphans,
}

impl SweepPass {
    fn next(self) -> Option<Self> {
        match self {
            Self::Jobs => Some(Self::StatusOrphans),
            Self::StatusOrphans => Some(Self::InfoOrphans),
            Self::InfoOrphans => None,
        }
    }

    /// The key family the pass walks.
    fn family(self) -> u8 {
        match self {
            Self::Jobs => prefix::JOB_STATUS,
            Self::StatusOrphans => prefix::DRAIN_STATUS,
            Self::InfoOrphans => prefix::DRAIN_INFO,
        }
    }
}

/// Progress checkpoint persisted after every batch.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
struct SweepProgress {
    pass: SweepPass,
    /// Last key the pass examined, hex-encoded; the next batch starts just
    /// after it.
    last_key: Option<String>,
    rows_scanned: u64,
    rows_written: u64,
}

/// Outcome of a run of the drain row sweep.
#[derive(Debug, Clone)]
pub struct DrainRowsBackfillResult {
    /// Rows inside the shard's range the sweep examined, across its passes.
    pub rows_scanned: u64,
    /// Jobs whose drain rows the sweep wrote, plus drain rows it deleted.
    pub rows_written: u64,
    /// Whether the shard's drain rows are readable.
    pub complete: bool,
    /// Whether the run stopped early because the shard is closing.
    pub cancelled: bool,
}

/// A row the enumerating scan found inside the shard's range.
struct Candidate {
    key: Vec<u8>,
    tenant: String,
    job_id: String,
    /// The enqueue time in a drain row's key; `None` in the jobs pass.
    enqueue_time_ms: Option<i64>,
}

struct SweepBatch {
    candidates: Vec<Candidate>,
    last_walked_key: Option<Vec<u8>>,
    exhausted: bool,
}

impl JobStoreShard {
    /// Apply the `drain_rows` setting at open: whether this owner writes
    /// drain rows, and whether the persisted marker lets it read them.
    ///
    /// With `read` off this owner does not vouch for the rows, so the marker
    /// and any sweep checkpoint are deleted: rows can go stale on either
    /// side of a checkpoint, and the next owner with `read` on sweeps from
    /// the start before it reads.
    pub(crate) async fn load_drain_rows_state(&self) -> Result<(), JobStoreShardError> {
        let gate = self.concurrency.drain_rows();
        gate.set_writes(self.drain_rows_config.writes());
        let marker_key = drain_rows_complete_key();
        let progress_key = drain_rows_backfill_progress_key();
        let marked = self.db.get(&marker_key).await?.is_some();
        if self.drain_rows_config.read {
            gate.set_readable(marked);
            return Ok(());
        }
        gate.set_readable(false);
        let checkpointed = self.db.get(&progress_key).await?.is_some();
        if marked || checkpointed {
            let mut batch = slatedb::WriteBatch::new();
            batch.delete(marker_key);
            batch.delete(progress_key);
            self.db.write(batch).await?;
            info!(
                shard = %self.name,
                marked,
                checkpointed,
                "drain rows: read is off; withdrew the completion marker and sweep checkpoint"
            );
        }
        Ok(())
    }

    /// Record that this shard's drain rows are complete, or withdraw that,
    /// bypassing the sweep.
    pub async fn set_drain_rows_readable(&self, readable: bool) -> Result<(), JobStoreShardError> {
        let key = drain_rows_complete_key();
        if readable {
            self.db.put(&key, [1u8]).await?;
        } else {
            self.db.delete(&key).await?;
        }
        self.concurrency.drain_rows().set_readable(readable);
        Ok(())
    }

    /// Run the drain row sweep until the shard's drain rows are readable (or
    /// the shard starts closing), resuming from the persisted checkpoint.
    /// Returns immediately when they already are.
    ///
    /// The jobs pass writes both drain rows of every non-terminal job from
    /// the rows stored under its id. The orphan passes then delete every
    /// drain row whose job is missing, terminal, or enqueued at another
    /// time. Foreground writes keep the rows of the jobs they touch current
    /// throughout, so when the last pass ends every drain row equals the row
    /// under its job's id.
    pub async fn backfill_drain_rows(
        &self,
        batch_size: usize,
        pause: Duration,
    ) -> Result<DrainRowsBackfillResult, JobStoreShardError> {
        let batch_size = batch_size.max(1);
        let result = |progress: &SweepProgress, complete, cancelled| DrainRowsBackfillResult {
            rows_scanned: progress.rows_scanned,
            rows_written: progress.rows_written,
            complete,
            cancelled,
        };
        if self.drain_rows_readable() {
            return Ok(result(&SweepProgress::default(), true, false));
        }
        let progress_key = drain_rows_backfill_progress_key();
        let mut progress = match self.db.get(&progress_key).await? {
            Some(data) => serde_json::from_slice::<SweepProgress>(&data).unwrap_or_default(),
            None => SweepProgress::default(),
        };
        info!(
            shard = %self.name,
            pass = ?progress.pass,
            resuming_from = ?progress.last_key,
            "starting drain row sweep"
        );

        loop {
            if self.cancellation.is_cancelled() {
                info!(
                    shard = %self.name,
                    rows_scanned = progress.rows_scanned,
                    rows_written = progress.rows_written,
                    "drain row sweep cancelled (shard closing)"
                );
                return Ok(result(&progress, false, true));
            }

            let batch = self.enumerate_drain_sweep(&progress, batch_size).await?;
            // A batch that walked nothing without exhausting the range was
            // cut short by cancellation; the loop head reports it next.
            if let Some(last_walked) = &batch.last_walked_key {
                let written = if batch.candidates.is_empty() {
                    0
                } else {
                    self.apply_drain_sweep_batch(progress.pass, &batch.candidates)
                        .await?
                };
                progress.rows_scanned += batch.candidates.len() as u64;
                progress.rows_written += written;
                progress.last_key = Some(hex::encode(last_walked));
                self.save_drain_sweep_progress(&progress).await?;
                debug!(
                    shard = %self.name,
                    pass = ?progress.pass,
                    rows_scanned = progress.rows_scanned,
                    rows_written = progress.rows_written,
                    "drain row sweep checkpoint"
                );
            }

            if batch.exhausted {
                match progress.pass.next() {
                    Some(pass) => {
                        progress.pass = pass;
                        progress.last_key = None;
                        self.save_drain_sweep_progress(&progress).await?;
                    }
                    None => break,
                }
            }
            if !pause.is_zero() {
                tokio::select! {
                    biased;
                    _ = self.cancellation.cancelled() => {}
                    _ = tokio::time::sleep(pause) => {}
                }
            }
        }

        // The marker and the checkpoint change together, so a restart never
        // sees a marker beside a checkpoint.
        let mut completion = slatedb::WriteBatch::new();
        completion.put(drain_rows_complete_key(), [1u8]);
        completion.delete(progress_key);
        self.db.write(completion).await?;
        self.concurrency.drain_rows().set_readable(true);
        info!(
            shard = %self.name,
            rows_scanned = progress.rows_scanned,
            rows_written = progress.rows_written,
            "drain row sweep complete"
        );
        Ok(result(&progress, true, false))
    }

    /// Spawn the background sweep at shard open when `read` is on and the
    /// shard has no completion marker. Starts after a shard-deterministic
    /// delay.
    pub(crate) fn spawn_drain_rows_backfill(self: &Arc<Self>) {
        let cfg = self.drain_rows_config.clone();
        if !cfg.read || self.drain_rows_readable() {
            return;
        }
        let shard = Arc::clone(self);
        let cancellation = self.cancellation.clone();
        let shard_name = self.name.clone();

        let task = tokio::spawn(async move {
            let jitter_ms = shard_name_jitter_ms(&shard_name, START_JITTER_MS);
            tokio::select! {
                biased;
                _ = cancellation.cancelled() => return,
                _ = tokio::time::sleep(Duration::from_millis(jitter_ms)) => {}
            }

            // The sweep is idempotent and resumes from its checkpoint, so an
            // error is retried with capped backoff rather than leaving the
            // shard on the rows under the job id until its next open.
            let mut backoff = Duration::from_secs(1);
            loop {
                match shard
                    .backfill_drain_rows(cfg.batch_size, Duration::from_millis(cfg.pause_ms))
                    .await
                {
                    Ok(_) => return,
                    Err(e) => error!(
                        shard = %shard_name,
                        error = %e,
                        retry_in_s = backoff.as_secs(),
                        "drain row sweep failed; retrying from its checkpoint"
                    ),
                }
                tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => return,
                    _ = tokio::time::sleep(backoff) => {}
                }
                backoff = (backoff * 2).min(MAX_RETRY_BACKOFF);
            }
        });
        match self.drain_rows_backfill_task.try_lock() {
            Ok(mut slot) => *slot = Some(task),
            Err(_) => {
                task.abort();
                error!(
                    shard = %self.name,
                    "drain row sweep task slot is held at open; sweep not started"
                );
            }
        }
    }

    async fn save_drain_sweep_progress(
        &self,
        progress: &SweepProgress,
    ) -> Result<(), JobStoreShardError> {
        let data = serde_json::to_vec(progress)
            .map_err(|e| JobStoreShardError::Codec(format!("drain row sweep checkpoint: {e}")))?;
        self.db
            .put(&drain_rows_backfill_progress_key(), &data)
            .await?;
        Ok(())
    }

    /// Pull up to `batch_size` rows of the current pass that may call for a
    /// write, after the checkpoint and outside any transaction. The walk is
    /// also bounded by rows examined, so a long run of rows that call for
    /// nothing still checkpoints, pauses, and observes cancellation.
    async fn enumerate_drain_sweep(
        &self,
        progress: &SweepProgress,
        batch_size: usize,
    ) -> Result<SweepBatch, JobStoreShardError> {
        let family = progress.pass.family();
        let range_end = end_bound(&[family]);
        let start = match &progress.last_key {
            Some(last) => {
                let mut key = hex::decode(last).map_err(|e| {
                    JobStoreShardError::Codec(format!("drain row sweep checkpoint: {e}"))
                })?;
                // The smallest key strictly greater than the checkpoint.
                key.push(0x00);
                key
            }
            None => vec![family],
        };

        let mut iter = self.db.scan::<Vec<u8>, _>(start..range_end).await?;
        let walk_limit = batch_size.saturating_mul(WALK_MULTIPLIER);
        let mut batch = SweepBatch {
            candidates: Vec::with_capacity(batch_size),
            last_walked_key: None,
            exhausted: false,
        };
        let mut walked = 0usize;
        while batch.candidates.len() < batch_size
            && walked < walk_limit
            && !self.cancellation.is_cancelled()
        {
            let Some(kv) = iter.next().await? else {
                batch.exhausted = true;
                break;
            };
            walked += 1;
            batch.last_walked_key = Some(kv.key.to_vec());
            let candidate = match progress.pass {
                SweepPass::Jobs => {
                    // A terminal job has no drain rows to write; the batch's
                    // transaction re-reads the rest.
                    if decode_job_status_owned(&kv.value).is_ok_and(|status| status.is_terminal()) {
                        continue;
                    }
                    parse_job_status_key(&kv.key).map(|parsed| Candidate {
                        key: kv.key.to_vec(),
                        tenant: parsed.tenant,
                        job_id: parsed.job_id,
                        enqueue_time_ms: None,
                    })
                }
                SweepPass::StatusOrphans | SweepPass::InfoOrphans => {
                    parse_drain_row_key(family, &kv.key).map(|parsed| Candidate {
                        key: kv.key.to_vec(),
                        tenant: parsed.tenant,
                        job_id: parsed.job_id,
                        enqueue_time_ms: Some(parsed.enqueue_time_ms),
                    })
                }
            };
            let Some(candidate) = candidate else {
                warn!(
                    shard = %self.name,
                    pass = ?progress.pass,
                    key = %hex::encode(&kv.key),
                    "drain row sweep: unparseable key"
                );
                continue;
            };
            if !self.range.contains_tenant(&candidate.tenant) {
                continue;
            }
            batch.candidates.push(candidate);
        }
        Ok(batch)
    }

    /// Apply one batch, returning the number of rows it changed. Each
    /// transaction re-reads the rows under the job id that it depends on, so
    /// a transition or delete that lands mid-batch conflicts with it. A
    /// conflicting batch is retried and then split into per-row
    /// transactions, so one busy job cannot hold up the rest.
    async fn apply_drain_sweep_batch(
        &self,
        pass: SweepPass,
        candidates: &[Candidate],
    ) -> Result<u64, JobStoreShardError> {
        match retry_on_txn_conflict("drain_rows_backfill", || {
            self.apply_drain_sweep_txn(pass, candidates)
        })
        .await
        {
            Err(JobStoreShardError::TransactionConflict(_)) if candidates.len() > 1 => {}
            result => return result,
        }
        let mut written = 0;
        for candidate in candidates {
            written += retry_on_txn_conflict("drain_rows_backfill_row", || {
                self.apply_drain_sweep_txn(pass, std::slice::from_ref(candidate))
            })
            .await?;
        }
        Ok(written)
    }

    async fn apply_drain_sweep_txn(
        &self,
        pass: SweepPass,
        candidates: &[Candidate],
    ) -> Result<u64, JobStoreShardError> {
        let txn = self.db.begin(IsolationLevel::SerializableSnapshot).await?;
        let mut written = 0;
        for candidate in candidates {
            let tenant = candidate.tenant.as_str();
            let job_id = candidate.job_id.as_str();
            let status_raw = txn.get(&job_status_key(tenant, job_id)).await?;
            let live_status = status_raw.as_ref().and_then(|raw| {
                decode_job_status_owned(raw)
                    .ok()
                    .filter(|status| !status.is_terminal())
            });
            let info_raw = match &live_status {
                Some(_) => txn.get(&job_info_key(tenant, job_id)).await?,
                None => None,
            };
            let info_enqueue_time_ms = info_raw
                .as_ref()
                .and_then(|raw| JobView::new(raw.clone()).ok())
                .map(|view| view.enqueue_time_ms());
            // Where the job's drain rows belong: the enqueue time its status
            // record carries, which every later status write keys them by,
            // else the one in its `JobInfo`.
            let live_enqueue_time_ms = live_status
                .as_ref()
                .and_then(|status| status.enqueue_time_ms.or(info_enqueue_time_ms));
            match pass {
                SweepPass::Jobs => {
                    let (Some(status_raw), Some(enqueue_time_ms)) =
                        (&status_raw, live_enqueue_time_ms)
                    else {
                        continue;
                    };
                    txn.put(
                        drain_status_key(tenant, enqueue_time_ms, job_id),
                        status_raw,
                    )?;
                    if let Some(info_raw) = &info_raw {
                        txn.put(drain_info_key(tenant, enqueue_time_ms, job_id), info_raw)?;
                    }
                    written += 1;
                }
                SweepPass::StatusOrphans | SweepPass::InfoOrphans => {
                    let backed = live_enqueue_time_ms.is_some()
                        && live_enqueue_time_ms == candidate.enqueue_time_ms
                        && (pass == SweepPass::StatusOrphans || info_raw.is_some());
                    if !backed && txn.get(&candidate.key).await?.is_some() {
                        txn.delete(&candidate.key)?;
                        written += 1;
                    }
                }
            }
        }
        if written > 0 {
            txn.commit().await?;
        }
        Ok(written)
    }
}
