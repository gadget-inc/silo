//! Shard-level job counters for high-performance job counting.
//!
//! These counters track:
//! - `total_jobs`: Count of all jobs that exist in the shard (not deleted)
//! - `completed_jobs`: Count of jobs that have reached a terminal state
//!   (Succeeded, Failed, or Cancelled)
//!
//! Counters use SlateDB's MergeOperator to avoid read-modify-write cycles. Instead of reading
//! the current value, modifying it, and writing it back, we write a delta (+1 or -1) that gets
//! merged at read time.
//!
//! Counter updates go through the `WriteBatcher::merge` method, which handles both batch and
//! transaction paths. For transactions, `TxnWriter::merge` calls `unmark_write` to exclude
//! counter keys from conflict detection, since these global shard-level keys would otherwise
//! cause excessive transaction conflicts under concurrent load.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::sync::{Arc, PoisonError};

use dashmap::mapref::entry::Entry;

use slatedb::bytes::Bytes;
use slatedb::{IsolationLevel, MergeOperator, MergeOperatorError};

use crate::codec::decode_job_status_owned;
use crate::job::{JobStatusKind, JobView};
use crate::job_store_shard::helpers::{WriteBatcher, now_epoch_ms};
use crate::job_store_shard::{JobStoreShard, JobStoreShardError};
use crate::keys::{
    concurrency_request_prefix, concurrency_requester_counter_key,
    concurrency_requester_counter_tenant_prefix, end_bound, job_info_key,
    parse_concurrency_request_key, parse_concurrency_requester_counter_key, parse_job_info_key,
    parse_job_status_key, prefix, shard_completed_jobs_counter_key, shard_total_jobs_counter_key,
    tenant_status_counter_key,
};
use crate::shard_range::ShardRange;

/// Shard job counters returned by get_counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ShardCounters {
    /// Total number of jobs in the shard (not deleted).
    pub total_jobs: i64,
    /// Number of jobs in terminal states (Succeeded, Failed, Cancelled).
    pub completed_jobs: i64,
}

pub const BACKGROUND_ACTION_QUEUE_SIZE_BUCKET: &str = "queue_size";
pub const BACKGROUND_ACTION_RUNNING_SIZE_BUCKET: &str = "running_size";
/// A job tagged with a user-provided `metadata["queue"]` value emits an
/// `explicit` series under that queue name.
pub const BACKGROUND_ACTION_EXPLICIT_QUEUE_KIND: &str = "explicit";
/// A job tagged with `metadata["platformConcurrencyQueue"]` (set by the
/// platform regardless of whether the developer also passed a user queue)
/// emits an `implicit` series under that platform queue name. Computing
/// `sum(implicit) - sum(explicit)` per `(tenant, task_group)` recovers the
/// "no user-specified queue" count without us synthesising it server-side.
pub const BACKGROUND_ACTION_IMPLICIT_QUEUE_KIND: &str = "implicit";

/// Stored queue counter row for background action metrics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackgroundActionQueueCounter {
    pub tenant: String,
    pub task_group: String,
    pub status_bucket: String,
    pub queue_kind: String,
    pub queue: String,
    pub count: i64,
}

/// How long a drained background action queue keeps reporting `0` before its
/// series leaves `/metrics`.
pub const BACKGROUND_ACTION_ZERO_RETENTION_MS: i64 = 5 * 60 * 1000;

/// Most expired drained counters one drain removes. Each drain queues one
/// entry, so this still clears a backlog, while the job request that drains a
/// queue does a bounded amount of cleanup. A `/metrics` request removes every
/// expired entry.
const BACKGROUND_ACTION_DRAINED_REMOVALS_PER_DRAIN: usize = 64;

/// Key of one in-memory background action queue counter:
/// `(tenant, task_group, status_bucket, queue_kind, queue)`.
pub(crate) type BackgroundActionQueueKey = (String, String, &'static str, &'static str, String);

/// Value of one in-memory background action queue counter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BackgroundActionQueueCount {
    /// The queue holds this many jobs (always > 0).
    Live(i64),
    /// The queue's count reached zero at `at_ms`.
    Drained { at_ms: i64 },
}

impl BackgroundActionQueueCount {
    fn live_count(self) -> i64 {
        match self {
            BackgroundActionQueueCount::Live(count) => count,
            BackgroundActionQueueCount::Drained { .. } => 0,
        }
    }
}

/// One series of the `silo_background_actions_*` gauges.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackgroundActionQueueSeries<'a> {
    pub tenant: &'a str,
    pub task_group: &'a str,
    /// [`BACKGROUND_ACTION_QUEUE_SIZE_BUCKET`] or [`BACKGROUND_ACTION_RUNNING_SIZE_BUCKET`].
    pub status_bucket: &'static str,
    /// [`BACKGROUND_ACTION_EXPLICIT_QUEUE_KIND`] or [`BACKGROUND_ACTION_IMPLICIT_QUEUE_KIND`].
    pub queue_kind: &'static str,
    pub queue: &'a str,
    pub value: u64,
}

/// Pop up to `limit` drained entries at the front of `drained` whose zero
/// retention has passed at `now_ms`.
fn pop_expired_drained(
    drained: &mut VecDeque<(i64, BackgroundActionQueueKey)>,
    now_ms: i64,
    limit: usize,
) -> Vec<(i64, BackgroundActionQueueKey)> {
    let cutoff_ms = now_ms.saturating_sub(BACKGROUND_ACTION_ZERO_RETENTION_MS);
    let mut expired = Vec::new();
    while expired.len() < limit
        && drained
            .front()
            .is_some_and(|(at_ms, _)| *at_ms <= cutoff_ms)
    {
        if let Some(entry) = drained.pop_front() {
            expired.push(entry);
        }
    }
    expired
}

#[derive(Debug, Clone)]
pub(crate) struct BackgroundActionMetricTransition {
    pub tenant: String,
    pub task_group: String,
    pub old_status: Option<JobStatusKind>,
    pub new_status: JobStatusKind,
    pub metadata: Vec<(String, String)>,
}

/// Optional lexicographic tenant bounds for scanning tenant status counters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TenantStatusCounterScanRange {
    pub start_tenant: Option<String>,
    pub start_inclusive: bool,
    pub end_tenant: Option<String>,
    pub end_inclusive: bool,
}

impl TenantStatusCounterScanRange {
    pub fn exact(tenant: impl Into<String>) -> Self {
        let tenant = tenant.into();
        Self {
            start_tenant: Some(tenant.clone()),
            start_inclusive: true,
            end_tenant: Some(tenant),
            end_inclusive: true,
        }
    }

    fn scan_bounds(&self) -> (Vec<u8>, Vec<u8>) {
        let start = match &self.start_tenant {
            Some(tenant) if self.start_inclusive => {
                crate::keys::tenant_status_counter_tenant_prefix(tenant)
            }
            Some(tenant) => {
                let prefix = crate::keys::tenant_status_counter_tenant_prefix(tenant);
                crate::keys::end_bound(&prefix)
            }
            None => crate::keys::tenant_status_counter_prefix(),
        };

        let end = match &self.end_tenant {
            Some(tenant) if self.end_inclusive => {
                let prefix = crate::keys::tenant_status_counter_tenant_prefix(tenant);
                crate::keys::end_bound(&prefix)
            }
            Some(tenant) => crate::keys::tenant_status_counter_tenant_prefix(tenant),
            None => {
                let prefix = crate::keys::tenant_status_counter_prefix();
                crate::keys::end_bound(&prefix)
            }
        };

        (start, end)
    }
}

impl ShardCounters {
    /// Calculate the number of open (non-terminal) jobs.
    pub fn open_jobs(&self) -> i64 {
        self.total_jobs.saturating_sub(self.completed_jobs)
    }
}

/// MergeOperator for counter keys that sums i64 deltas.
///
/// This operator treats both the existing value and operands as little-endian i64s
/// and sums them together. This allows counters to be incremented/decremented
/// without reading the current value first.
#[derive(Debug)]
pub struct CounterMergeOperator;

impl MergeOperator for CounterMergeOperator {
    fn merge(
        &self,
        _key: &Bytes,
        existing_value: Option<Bytes>,
        operand: Bytes,
    ) -> Result<Bytes, MergeOperatorError> {
        let existing = existing_value.map(|v| decode_counter(&v)).unwrap_or(0);
        let delta = decode_counter(&operand);
        let new_value = existing.saturating_add(delta);
        Ok(Bytes::copy_from_slice(&encode_counter(new_value)))
    }

    fn merge_batch(
        &self,
        _key: &Bytes,
        existing_value: Option<Bytes>,
        operands: &[Bytes],
    ) -> Result<Bytes, MergeOperatorError> {
        let mut total = existing_value.map(|v| decode_counter(&v)).unwrap_or(0);

        for operand in operands {
            let delta = decode_counter(operand);
            total = total.saturating_add(delta);
        }

        Ok(Bytes::copy_from_slice(&encode_counter(total)))
    }
}

/// Create an Arc'd CounterMergeOperator for use with DbBuilder.
pub fn counter_merge_operator() -> Arc<CounterMergeOperator> {
    Arc::new(CounterMergeOperator)
}

/// Helper to encode an i64 counter value as bytes.
pub(crate) fn encode_counter(value: i64) -> [u8; 8] {
    value.to_le_bytes()
}

/// Helper to decode an i64 counter value from bytes.
pub(crate) fn decode_counter(bytes: &[u8]) -> i64 {
    if bytes.len() >= 8 {
        let arr: [u8; 8] = bytes[..8].try_into().unwrap_or([0; 8]);
        i64::from_le_bytes(arr)
    } else {
        0
    }
}

pub(crate) fn background_action_status_bucket(status: JobStatusKind) -> Option<&'static str> {
    match status {
        JobStatusKind::Scheduled => Some(BACKGROUND_ACTION_QUEUE_SIZE_BUCKET),
        JobStatusKind::Running => Some(BACKGROUND_ACTION_RUNNING_SIZE_BUCKET),
        JobStatusKind::Succeeded | JobStatusKind::Failed | JobStatusKind::Cancelled => None,
    }
}

pub(crate) fn background_action_queue_counter_transition_is_relevant(
    old_status: Option<JobStatusKind>,
    new_status: JobStatusKind,
) -> bool {
    old_status
        .and_then(background_action_status_bucket)
        .is_some()
        || background_action_status_bucket(new_status).is_some()
}

fn background_action_metadata_value<'a>(
    metadata: &'a [(String, String)],
    key: &str,
) -> Option<&'a str> {
    metadata
        .iter()
        .find_map(|(k, v)| (k == key).then_some(v.as_str()))
}

impl JobStoreShard {
    /// Get the current job counters for this shard.
    pub async fn get_counters(&self) -> Result<ShardCounters, JobStoreShardError> {
        let total_key = shard_total_jobs_counter_key();
        let completed_key = shard_completed_jobs_counter_key();

        let total_jobs = match self.db.get(&total_key).await? {
            Some(bytes) => decode_counter(&bytes),
            None => 0,
        };

        let completed_jobs = match self.db.get(&completed_key).await? {
            Some(bytes) => decode_counter(&bytes),
            None => 0,
        };

        Ok(ShardCounters {
            total_jobs,
            completed_jobs,
        })
    }

    /// Increment the total jobs counter.
    pub(crate) fn increment_total_jobs_counter(
        &self,
        writer: &mut impl WriteBatcher,
    ) -> Result<(), JobStoreShardError> {
        let key = shard_total_jobs_counter_key();
        writer.merge(&key, encode_counter(1))?;
        Ok(())
    }

    /// Decrement the total jobs counter.
    pub(crate) fn decrement_total_jobs_counter(
        &self,
        writer: &mut impl WriteBatcher,
    ) -> Result<(), JobStoreShardError> {
        let key = shard_total_jobs_counter_key();
        writer.merge(&key, encode_counter(-1))?;
        Ok(())
    }

    /// Increment the completed jobs counter.
    pub(crate) fn increment_completed_jobs_counter(
        &self,
        writer: &mut impl WriteBatcher,
    ) -> Result<(), JobStoreShardError> {
        let key = shard_completed_jobs_counter_key();
        writer.merge(&key, encode_counter(1))?;
        Ok(())
    }

    /// Decrement the completed jobs counter.
    pub(crate) fn decrement_completed_jobs_counter(
        &self,
        writer: &mut impl WriteBatcher,
    ) -> Result<(), JobStoreShardError> {
        let key = shard_completed_jobs_counter_key();
        writer.merge(&key, encode_counter(-1))?;
        Ok(())
    }

    /// Apply a signed delta to background action queue counters for this job
    /// metadata and status. Terminal statuses are intentionally not
    /// represented as gauges.
    pub(crate) fn apply_background_action_queue_counter_delta(
        &self,
        tenant: &str,
        task_group: &str,
        status: JobStatusKind,
        metadata: &[(String, String)],
        delta: i64,
    ) {
        let Some(status_bucket) = background_action_status_bucket(status) else {
            return;
        };

        if let Some(queue) = background_action_metadata_value(metadata, "queue") {
            self.apply_background_action_queue_counter_delta_for_key(
                tenant,
                task_group,
                status_bucket,
                BACKGROUND_ACTION_EXPLICIT_QUEUE_KIND,
                queue,
                delta,
            );
        }

        if let Some(queue) = background_action_metadata_value(metadata, "platformConcurrencyQueue")
        {
            self.apply_background_action_queue_counter_delta_for_key(
                tenant,
                task_group,
                status_bucket,
                BACKGROUND_ACTION_IMPLICIT_QUEUE_KIND,
                queue,
                delta,
            );
        }
    }

    /// Apply the background-action queue counter movement for one status
    /// transition. Terminal statuses are intentionally not represented in the
    /// gauges; failure/cancellation visibility is emitted as event counters.
    pub(crate) fn apply_background_action_queue_counter_transition(
        &self,
        tenant: &str,
        task_group: &str,
        old_status: Option<JobStatusKind>,
        new_status: JobStatusKind,
        metadata: &[(String, String)],
    ) {
        if old_status
            .and_then(background_action_status_bucket)
            .is_some()
        {
            let old_status = old_status.expect("checked above");
            self.apply_background_action_queue_counter_delta(
                tenant, task_group, old_status, metadata, -1,
            );
        }
        if background_action_status_bucket(new_status).is_some() {
            self.apply_background_action_queue_counter_delta(
                tenant, task_group, new_status, metadata, 1,
            );
        }
    }

    /// Reverse a previously applied background-action queue counter transition.
    pub(crate) fn rollback_background_action_queue_counter_transition(
        &self,
        tenant: &str,
        task_group: &str,
        old_status: Option<JobStatusKind>,
        new_status: JobStatusKind,
        metadata: &[(String, String)],
    ) {
        if background_action_status_bucket(new_status).is_some() {
            self.apply_background_action_queue_counter_delta(
                tenant, task_group, new_status, metadata, -1,
            );
        }
        if old_status
            .and_then(background_action_status_bucket)
            .is_some()
        {
            let old_status = old_status.expect("checked above");
            self.apply_background_action_queue_counter_delta(
                tenant, task_group, old_status, metadata, 1,
            );
        }
    }

    pub(crate) fn rollback_background_action_metric_gauge_transition(
        &self,
        transition: &BackgroundActionMetricTransition,
    ) {
        self.rollback_background_action_queue_counter_transition(
            &transition.tenant,
            &transition.task_group,
            transition.old_status,
            transition.new_status,
            &transition.metadata,
        );
    }

    pub(crate) fn rollback_background_action_metric_gauge_transitions(
        &self,
        transitions: &[BackgroundActionMetricTransition],
    ) {
        for transition in transitions {
            self.rollback_background_action_metric_gauge_transition(transition);
        }
    }

    fn apply_background_action_queue_counter_delta_for_key(
        &self,
        tenant: &str,
        task_group: &str,
        status_bucket: &'static str,
        queue_kind: &'static str,
        queue: &str,
        delta: i64,
    ) {
        let key: BackgroundActionQueueKey = (
            tenant.to_string(),
            task_group.to_string(),
            status_bucket,
            queue_kind,
            queue.to_string(),
        );
        let drained = match self.background_action_queue_counts.entry(key) {
            Entry::Occupied(mut entry) => {
                let next = entry.get().live_count().saturating_add(delta);
                if next > 0 {
                    entry.insert(BackgroundActionQueueCount::Live(next));
                    None
                } else if matches!(entry.get(), BackgroundActionQueueCount::Drained { .. }) {
                    None
                } else {
                    let at_ms = now_epoch_ms();
                    entry.insert(BackgroundActionQueueCount::Drained { at_ms });
                    Some((at_ms, entry.key().clone()))
                }
            }
            Entry::Vacant(entry) => {
                if delta > 0 {
                    entry.insert(BackgroundActionQueueCount::Live(delta));
                }
                None
            }
        };
        // The map entry's lock is released before the drained queue's lock is
        // taken, so the two locks are never held together.
        if let Some((at_ms, key)) = drained {
            self.note_background_action_queue_drained(at_ms, key);
        }
    }

    /// Record that `key` drained at `at_ms`, and drop up to
    /// [`BACKGROUND_ACTION_DRAINED_REMOVALS_PER_DRAIN`] drained counters whose
    /// zero retention has passed.
    fn note_background_action_queue_drained(&self, at_ms: i64, key: BackgroundActionQueueKey) {
        let expired = {
            let mut drained = self
                .background_action_drained
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            drained.push_back((at_ms, key));
            pop_expired_drained(
                &mut drained,
                at_ms,
                BACKGROUND_ACTION_DRAINED_REMOVALS_PER_DRAIN,
            )
        };
        self.remove_expired_background_action_counters(expired);
    }

    fn purge_expired_background_action_counters(&self, now_ms: i64) {
        let expired = {
            let mut drained = self
                .background_action_drained
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            pop_expired_drained(&mut drained, now_ms, usize::MAX)
        };
        self.remove_expired_background_action_counters(expired);
    }

    fn remove_expired_background_action_counters(
        &self,
        expired: Vec<(i64, BackgroundActionQueueKey)>,
    ) {
        for (at_ms, key) in expired {
            // A counter that refilled, or drained again later, keeps its entry.
            self.background_action_queue_counts
                .remove_if(&key, |_, count| {
                    *count == BackgroundActionQueueCount::Drained { at_ms }
                });
        }
    }

    /// Snapshot the background action queue counters for this shard that
    /// currently hold jobs.
    ///
    /// Each counter is tagged with its `queue_kind` (`explicit` for user-named
    /// queues, `implicit` for the platform queue). Dashboards reconstruct the
    /// "actions without a user-named queue" total as
    /// `sum(implicit) - sum(explicit)` per `(tenant, task_group)`.
    pub fn snapshot_background_action_queue_counters(&self) -> Vec<BackgroundActionQueueCounter> {
        let mut results = Vec::new();
        for entry in self.background_action_queue_counts.iter() {
            let BackgroundActionQueueCount::Live(count) = *entry.value() else {
                continue;
            };
            let (tenant, task_group, status_bucket, queue_kind, queue) = entry.key();
            results.push(BackgroundActionQueueCounter {
                tenant: tenant.clone(),
                task_group: task_group.clone(),
                status_bucket: status_bucket.to_string(),
                queue_kind: queue_kind.to_string(),
                queue: queue.clone(),
                count,
            });
        }
        results
    }

    /// Call `f` with every background action gauge series this shard exports
    /// at `now_ms`: each queue that holds jobs, and each queue that drained
    /// less than [`BACKGROUND_ACTION_ZERO_RETENTION_MS`] ago with a value of
    /// `0`. Drained counters past their retention are dropped first.
    pub fn for_each_background_action_queue_series(
        &self,
        now_ms: i64,
        mut f: impl FnMut(BackgroundActionQueueSeries<'_>),
    ) {
        self.purge_expired_background_action_counters(now_ms);
        let cutoff_ms = now_ms.saturating_sub(BACKGROUND_ACTION_ZERO_RETENTION_MS);
        for entry in self.background_action_queue_counts.iter() {
            let value = match *entry.value() {
                BackgroundActionQueueCount::Live(count) => u64::try_from(count).unwrap_or(0),
                BackgroundActionQueueCount::Drained { at_ms } if at_ms > cutoff_ms => 0,
                BackgroundActionQueueCount::Drained { .. } => continue,
            };
            let (tenant, task_group, status_bucket, queue_kind, queue) = entry.key();
            f(BackgroundActionQueueSeries {
                tenant,
                task_group,
                status_bucket,
                queue_kind,
                queue,
                value,
            });
        }
    }

    /// Number of background action queue counters this shard holds in memory:
    /// queues that hold jobs plus drained queues still inside their zero
    /// retention.
    pub fn background_action_queue_counter_entries(&self) -> usize {
        self.background_action_queue_counts.len()
    }

    /// Scan all tenant status counters for this shard.
    ///
    /// Returns a vec of (tenant, status_kind, count) tuples, optionally limited
    /// to a lexicographic tenant range, filtered to only include tenants that
    /// belong to this shard's range. Entries with count <= 0 are excluded.
    pub async fn scan_tenant_status_counters(
        &self,
        tenant_range: Option<TenantStatusCounterScanRange>,
    ) -> Result<Vec<(String, String, i64)>, JobStoreShardError> {
        use crate::keys::{
            end_bound, parse_tenant_status_counter_key, tenant_status_counter_prefix,
        };

        let (start, end) = tenant_range
            .as_ref()
            .map(TenantStatusCounterScanRange::scan_bounds)
            .unwrap_or_else(|| {
                let prefix = tenant_status_counter_prefix();
                let end = end_bound(&prefix);
                (prefix, end)
            });

        if start >= end {
            return Ok(Vec::new());
        }

        let range = self.get_range();

        let mut iter = self.db.scan::<Vec<u8>, _>(start..end).await?;
        let mut results = Vec::new();

        while let Some(kv) = iter.next().await? {
            if let Some(parsed) = parse_tenant_status_counter_key(&kv.key) {
                if !range.contains_tenant(&parsed.tenant) {
                    continue;
                }
                let count = decode_counter(&kv.value);
                if count > 0 {
                    results.push((parsed.tenant, parsed.status_kind, count));
                }
            }
        }

        Ok(results)
    }

    /// Sum the live job counters for a single tenant across all status kinds.
    ///
    /// Unlike [`scan_tenant_status_counters`], this does **not** apply the
    /// shard-range filter: it counts every counter row physically present for
    /// the tenant, matching the semantics of a physical
    /// `COUNT(*) FROM jobs WHERE tenant = ...` scan (which counts rows regardless
    /// of routing). This is the value served for that query shape when
    /// `count_from_status_counters` is enabled.
    pub async fn count_tenant_live_jobs(&self, tenant: &str) -> Result<i64, JobStoreShardError> {
        use crate::keys::{
            end_bound, parse_tenant_status_counter_key, tenant_status_counter_tenant_prefix,
        };

        let start = tenant_status_counter_tenant_prefix(tenant);
        let end = end_bound(&start);
        let mut iter = self.db.scan::<Vec<u8>, _>(start..end).await?;
        let mut total: i64 = 0;
        while let Some(kv) = iter.next().await? {
            if parse_tenant_status_counter_key(&kv.key).is_some() {
                let count = decode_counter(&kv.value);
                if count > 0 {
                    total += count;
                }
            }
        }
        Ok(total)
    }

    /// The tenant's live job count across `kinds`, summed from the per-status
    /// counters: one point read per kind, no index walk. A counter driven
    /// below zero by reconciliation lag counts as zero, as in
    /// [`Self::count_tenant_live_jobs`].
    pub async fn count_tenant_jobs_in_kinds(
        &self,
        tenant: &str,
        kinds: &[JobStatusKind],
    ) -> Result<i64, JobStoreShardError> {
        use crate::keys::tenant_status_counter_key;

        let mut total: i64 = 0;
        for kind in kinds {
            if let Some(raw) = self
                .db
                .get(&tenant_status_counter_key(tenant, kind.as_str()))
                .await?
            {
                total += decode_counter(&raw).max(0);
            }
        }
        Ok(total)
    }

    /// Get the current concurrency requester count for a specific tenant/queue.
    pub async fn get_concurrency_requester_count(
        &self,
        tenant: &str,
        queue: &str,
    ) -> Result<i64, JobStoreShardError> {
        let key = concurrency_requester_counter_key(tenant, queue);
        match self.db.get(&key).await? {
            Some(bytes) => Ok(decode_counter(&bytes)),
            None => Ok(0),
        }
    }

    /// Scan all concurrency requester counters for a specific tenant.
    /// Returns a list of (queue_name, count) pairs.
    pub async fn scan_concurrency_requester_counters(
        &self,
        tenant: &str,
    ) -> Result<Vec<(String, i64)>, JobStoreShardError> {
        let prefix = concurrency_requester_counter_tenant_prefix(tenant);
        let end = end_bound(&prefix);
        let mut iter = self.db.scan::<Vec<u8>, _>(prefix..end).await?;
        let mut results = Vec::new();
        loop {
            match iter.next().await {
                Ok(Some(kv)) => {
                    if let Some(parsed) = parse_concurrency_requester_counter_key(&kv.key) {
                        let count = decode_counter(&kv.value);
                        if count > 0 {
                            results.push((parsed.queue, count));
                        }
                    }
                }
                Ok(None) => break,
                Err(e) => return Err(JobStoreShardError::from(e)),
            }
        }
        Ok(results)
    }

    /// Scan all concurrency requester counters across all tenants.
    /// Returns a list of (tenant, queue_name, count) tuples.
    pub async fn scan_all_concurrency_requester_counters(
        &self,
    ) -> Result<Vec<(String, String, i64)>, JobStoreShardError> {
        let prefix = vec![crate::keys::prefix::COUNTER_CONCURRENCY_REQUESTERS];
        let end = end_bound(&prefix);
        let mut iter = self.db.scan::<Vec<u8>, _>(prefix..end).await?;
        let mut results = Vec::new();
        loop {
            match iter.next().await {
                Ok(Some(kv)) => {
                    if let Some(parsed) = parse_concurrency_requester_counter_key(&kv.key) {
                        let count = decode_counter(&kv.value);
                        if count > 0 {
                            results.push((parsed.tenant, parsed.queue, count));
                        }
                    }
                }
                Ok(None) => break,
                Err(e) => return Err(JobStoreShardError::from(e)),
            }
        }
        Ok(results)
    }

    /// Re-derive shard-level and per-tenant counter truth by scanning the
    /// `JOB_INFO` and `JOB_STATUS` source-of-truth keys, then write a single
    /// signed merge operand per counter to correct any drift. Then recount
    /// every in-range per-queue concurrency requester counter from its live
    /// request rows (see [`Self::recount_requester_counter`]).
    ///
    /// Drift is expected because the standalone `silo-compactor` drops terminal
    /// job rows during compaction without a writable `Db` handle and therefore
    /// cannot decrement counters at drop time. This method is the sole owner of
    /// counter truth in steady state.
    ///
    /// The pass is best-effort: if any individual scan or merge fails, a
    /// `warn!` is logged and the rest of the pass continues. Concurrent writes
    /// during the job scans can leave those corrected values slightly off; the
    /// next pass corrects that drift. The requester recount is exact under
    /// concurrent traffic.
    pub async fn reconcile_counters(&self, range: &ShardRange) -> ReconcileSummary {
        let mut summary = ReconcileSummary::default();

        // Single shared walk of the JOB_STATUS prefix feeds both the
        // shard-level `completed_jobs` correction and every per-tenant
        // `tenant_status_counter` correction.
        let truth = match self.scan_job_status_truth(range).await {
            Ok(t) => {
                summary.scanned_jobs = t.scanned_jobs;
                Some(t)
            }
            Err(e) => {
                summary.failed += 1;
                tracing::warn!(
                    shard = %self.name,
                    error = %e,
                    "counter reconcile: JOB_STATUS scan failed; \
                     completed_jobs and tenant_status counters will remain stale until next pass"
                );
                None
            }
        };

        match self.reconcile_shard_counters(range, truth.as_ref()).await {
            Ok(corrected) => summary.corrected += corrected,
            Err(e) => {
                summary.failed += 1;
                tracing::warn!(
                    shard = %self.name,
                    error = %e,
                    "counter reconcile failed (shard counters); shard counters will remain stale until next pass"
                );
            }
        }

        if let Some(t) = truth.as_ref() {
            match self.reconcile_tenant_status_counters(range, t).await {
                Ok(corrected) => summary.corrected += corrected,
                Err(e) => {
                    summary.failed += 1;
                    tracing::warn!(
                        shard = %self.name,
                        error = %e,
                        "counter reconcile failed (tenant status counters); per-tenant counters will remain stale until next pass"
                    );
                }
            }
        }

        match self.reconcile_requester_counters(range).await {
            Ok(outcome) => {
                summary.corrected += outcome.corrected;
                summary.requester_counters_corrected += outcome.corrected;
                summary.failed += outcome.failed;
            }
            Err(e) => {
                summary.failed += 1;
                tracing::warn!(
                    shard = %self.name,
                    error = %e,
                    "counter reconcile failed (requester counters); per-queue requester counters will remain stale until next pass"
                );
            }
        }

        summary
    }

    /// Recount one queue's concurrency requester counter from its live request
    /// rows and merge the difference. Returns the delta applied, `0` when the
    /// counter was already correct.
    ///
    /// The counter read and the scan of the request rows are opened in one
    /// snapshot-isolation transaction, so both see the queue as of one
    /// instant and the delta is exact for it. The transaction is dropped as
    /// soon as the scan is open, before any row is counted: the scan reads
    /// the SlateDB state it captured when it was opened, bounded by the
    /// transaction's sequence number, and needs nothing from the transaction
    /// after that. An open transaction keeps SlateDB from collapsing every
    /// merge operand written on the shard after it began (see
    /// [`crate::concurrency::ConcurrencyManager::requester_count`]), so the
    /// recount holds one for a counter read and a scan open, not for a count
    /// that takes as long as the queue's request range is long.
    ///
    /// Every other writer of the counter only merges signed deltas, and
    /// merge is commutative, so requests enqueued, granted or cancelled after
    /// that instant still land on the corrected value, and the correction is
    /// itself one merged delta that cannot conflict with them. Recounts on
    /// one shard are serialized from snapshot to correction, since a second
    /// recount that snapshotted the same drift would merge the same delta
    /// again. A counter row with no live request rows is corrected to zero;
    /// the row is kept.
    pub async fn recount_requester_counter(
        &self,
        tenant: &str,
        queue: &str,
    ) -> Result<i64, JobStoreShardError> {
        self.recount_requester_counter_inner(tenant, queue, std::future::ready(()))
            .await
    }

    /// Test-only: [`Self::recount_requester_counter`] that awaits
    /// `after_snapshot` once the counter has been read and the scan of the
    /// request rows is open, before any row is counted, so a test can land
    /// concurrent writes and flushes inside that window.
    #[doc(hidden)]
    pub async fn recount_requester_counter_for_test<F>(
        &self,
        tenant: &str,
        queue: &str,
        after_snapshot: F,
    ) -> Result<i64, JobStoreShardError>
    where
        F: Future<Output = ()>,
    {
        self.recount_requester_counter_inner(tenant, queue, after_snapshot)
            .await
    }

    async fn recount_requester_counter_inner<F>(
        &self,
        tenant: &str,
        queue: &str,
        after_snapshot: F,
    ) -> Result<i64, JobStoreShardError>
    where
        F: Future<Output = ()>,
    {
        let _serialized = self.requester_recount_lock.lock().await;

        let counter_key = concurrency_requester_counter_key(tenant, queue);
        let (previous, mut iter) = {
            let txn = self.db.begin(IsolationLevel::Snapshot).await?;
            let previous = match txn.get(&counter_key).await? {
                Some(bytes) => decode_counter(&bytes),
                None => 0,
            };
            let start = concurrency_request_prefix(tenant, queue);
            let end = end_bound(&start);
            let iter = txn.scan::<Vec<u8>, _>(start..end).await?;
            (previous, iter)
        };

        after_snapshot.await;

        let mut live_rows: i64 = 0;
        while let Some(kv) = iter.next().await? {
            if parse_concurrency_request_key(&kv.key).is_some() {
                live_rows += 1;
            }
        }
        drop(iter);

        let delta = live_rows.saturating_sub(previous);
        if delta == 0 {
            return Ok(0);
        }

        self.db.merge(&counter_key, encode_counter(delta)).await?;

        tracing::warn!(
            shard = %self.name,
            tenant = %tenant,
            queue = %queue,
            previous,
            live_rows,
            delta,
            "requester counter recount: corrected counter to live request row count"
        );

        Ok(delta)
    }

    /// Recount every per-queue requester counter under `tenant` on this
    /// shard. Walks the tenant's requester counter rows, so a queue is
    /// visited once a counter row exists for it, and runs
    /// [`Self::recount_requester_counter`] on each. Safe to run on a live
    /// tenant; the operator action behind the console's recount button.
    pub async fn recount_tenant_requesters(
        &self,
        tenant: &str,
    ) -> Result<TenantRequesterRecountStats, JobStoreShardError> {
        let start = concurrency_requester_counter_tenant_prefix(tenant);
        let end = end_bound(&start);
        let mut iter = self.db.scan::<Vec<u8>, _>(start..end).await?;
        let mut queues = Vec::new();
        while let Some(kv) = iter.next().await? {
            if let Some(parsed) = parse_concurrency_requester_counter_key(&kv.key) {
                queues.push(parsed.queue);
            }
        }
        drop(iter);

        let mut stats = TenantRequesterRecountStats::default();
        for queue in queues {
            let delta = self.recount_requester_counter(tenant, &queue).await?;
            stats.queues_scanned += 1;
            if delta != 0 {
                stats.queues_corrected += 1;
            }
        }
        Ok(stats)
    }

    /// Recount every in-range per-queue requester counter on this shard. Walks
    /// the requester counter prefix, so a queue is visited once a counter row
    /// exists for it, which is the case for any queue that has ever parked a
    /// request. A queue that fails to recount is logged and skipped; the
    /// remaining queues are still visited.
    async fn reconcile_requester_counters(
        &self,
        range: &ShardRange,
    ) -> Result<RequesterReconcileOutcome, JobStoreShardError> {
        let start = vec![prefix::COUNTER_CONCURRENCY_REQUESTERS];
        let end = end_bound(&start);
        let mut iter = self
            .db
            .scan_with_options::<Vec<u8>, _>(start..end, &crate::scan_options())
            .await?;
        let mut queues = Vec::new();
        while let Some(kv) = iter.next().await? {
            if let Some(parsed) = parse_concurrency_requester_counter_key(&kv.key)
                && range.contains_tenant(&parsed.tenant)
            {
                queues.push((parsed.tenant, parsed.queue));
            }
        }
        drop(iter);

        let mut outcome = RequesterReconcileOutcome::default();
        for (tenant, queue) in queues {
            match self.recount_requester_counter(&tenant, &queue).await {
                Ok(0) => {}
                Ok(_) => outcome.corrected += 1,
                Err(e) => {
                    outcome.failed += 1;
                    tracing::warn!(
                        shard = %self.name,
                        tenant = %tenant,
                        queue = %queue,
                        error = %e,
                        "counter reconcile: requester counter recount failed; counter will remain stale until next pass"
                    );
                }
            }
        }
        Ok(outcome)
    }

    /// Walk the `JOB_STATUS` prefix once and aggregate everything either
    /// downstream reconciler needs into a single [`JobStatusTruth`].
    ///
    /// Range-filtered. Decode failures are logged at warn (not silently
    /// skipped) and the row is dropped from both aggregations.
    pub async fn scan_job_status_truth(
        &self,
        range: &ShardRange,
    ) -> Result<JobStatusTruth, JobStoreShardError> {
        let mut truth = JobStatusTruth::default();
        let status_prefix = vec![prefix::JOB_STATUS];
        let status_end = end_bound(&status_prefix);
        let mut iter = self
            .db
            .scan_with_options::<Vec<u8>, _>(status_prefix..status_end, &crate::scan_options())
            .await?;
        while let Some(kv) = iter.next().await? {
            let Some(parsed) = parse_job_status_key(&kv.key) else {
                continue;
            };
            if !range.contains_tenant(&parsed.tenant) {
                continue;
            }
            truth.scanned_jobs += 1;
            match decode_job_status_owned(&kv.value) {
                Ok(status) => {
                    if status.is_terminal() {
                        truth.completed_jobs += 1;
                    }
                    *truth
                        .per_tenant_status
                        .entry((parsed.tenant.clone(), status.kind.as_str().to_owned()))
                        .or_insert(0) += 1;
                }
                Err(e) => {
                    tracing::warn!(
                        shard = %self.name,
                        tenant = %parsed.tenant,
                        job_id = %parsed.job_id,
                        error = %e,
                        "counter reconcile: failed to decode job status, skipping row"
                    );
                }
            }
        }
        Ok(truth)
    }

    /// Reconcile the two shard-level counters (`total_jobs`, `completed_jobs`).
    ///
    /// `total_jobs` is derived from a fresh `JOB_INFO` scan (canonical source
    /// of truth, different prefix). `completed_jobs` is read from the
    /// precomputed `truth`. When `truth` is `None` (the upstream JOB_STATUS
    /// scan failed) we still correct `total_jobs` and skip `completed_jobs`.
    async fn reconcile_shard_counters(
        &self,
        range: &ShardRange,
        truth: Option<&JobStatusTruth>,
    ) -> Result<u64, JobStoreShardError> {
        let mut total_jobs_truth: i64 = 0;
        let info_prefix = vec![prefix::JOB_INFO];
        let info_end = end_bound(&info_prefix);
        let mut iter = self
            .db
            .scan_with_options::<Vec<u8>, _>(info_prefix..info_end, &crate::scan_options())
            .await?;
        while let Some(kv) = iter.next().await? {
            if let Some(parsed) = parse_job_info_key(&kv.key)
                && range.contains_tenant(&parsed.tenant)
            {
                total_jobs_truth += 1;
            }
        }

        let mut corrected: u64 = 0;
        corrected += self
            .apply_counter_correction(shard_total_jobs_counter_key(), total_jobs_truth)
            .await?;
        if let Some(t) = truth {
            corrected += self
                .apply_counter_correction(shard_completed_jobs_counter_key(), t.completed_jobs)
                .await?;
        }

        Ok(corrected)
    }

    /// Reconcile per-tenant per-status counters using a precomputed truth
    /// from [`scan_job_status_truth`]. Drives stale stored counters (including
    /// zombies that should be 0) to match `truth.per_tenant_status`.
    /// Returns the number of counters that received a non-zero correction.
    async fn reconcile_tenant_status_counters(
        &self,
        _range: &ShardRange,
        truth: &JobStatusTruth,
    ) -> Result<u64, JobStoreShardError> {
        // Enumerate existing stored counters in this shard's range so we can
        // explicitly drive zombies (counter > 0 but no matching JOB_STATUS) to
        // zero. `scan_tenant_status_counters` already filters by shard range
        // and only returns count > 0 rows — exactly the set we might need to
        // zero out.
        let existing = self.scan_tenant_status_counters(None).await?;

        let mut corrected: u64 = 0;
        let mut truth_remaining = truth.per_tenant_status.clone();

        for (tenant, kind, _current) in existing {
            let want = truth_remaining
                .remove(&(tenant.clone(), kind.clone()))
                .unwrap_or(0);
            let key = tenant_status_counter_key(&tenant, &kind);
            corrected += self.apply_counter_correction(key, want).await?;
        }

        // Anything remaining in `truth_remaining` has no existing stored
        // counter (or its existing value was filtered out as <= 0). Issue a
        // fresh delta from 0.
        for ((tenant, kind), want) in truth_remaining {
            if want != 0 {
                let key = tenant_status_counter_key(&tenant, &kind);
                corrected += self.apply_counter_correction(key, want).await?;
            }
        }

        Ok(corrected)
    }

    /// Read `key`, compute `delta = truth - current`, and merge the delta if
    /// non-zero. Returns 1 if a merge was issued, 0 otherwise.
    async fn apply_counter_correction(
        &self,
        key: Vec<u8>,
        truth: i64,
    ) -> Result<u64, JobStoreShardError> {
        let current = match self.db.get(&key).await? {
            Some(b) => decode_counter(&b),
            None => 0,
        };
        let delta = truth.saturating_sub(current);
        if delta == 0 {
            return Ok(0);
        }
        self.db.merge(&key, &encode_counter(delta)).await?;
        Ok(1)
    }

    /// Rebuild the sparse in-memory background action queue counters from
    /// current Scheduled/Running job rows. This runs at shard open so
    /// process-local counters recover after a restart without durable queue
    /// counter state.
    pub async fn rebuild_background_action_queue_counters(
        &self,
        range: &ShardRange,
    ) -> Result<(), JobStoreShardError> {
        // Drained entries are cleared before the counters: a drain recorded in
        // between leaves an entry whose counter is gone, which expiry skips,
        // whereas the other order could leave a drained counter with no entry
        // to expire it.
        self.background_action_drained
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        self.background_action_queue_counts.clear();

        let status_prefix = vec![prefix::JOB_STATUS];
        let status_end = end_bound(&status_prefix);
        let mut iter = self
            .db
            .scan_with_options::<Vec<u8>, _>(status_prefix..status_end, &crate::scan_options())
            .await?;
        while let Some(kv) = iter.next().await? {
            let Some(parsed) = parse_job_status_key(&kv.key) else {
                continue;
            };
            if !range.contains_tenant(&parsed.tenant) {
                continue;
            }

            let status = match decode_job_status_owned(&kv.value) {
                Ok(status) => status,
                Err(e) => {
                    tracing::warn!(
                        shard = %self.name,
                        tenant = %parsed.tenant,
                        job_id = %parsed.job_id,
                        error = %e,
                        "background action queue counter rebuild: failed to decode job status, skipping row"
                    );
                    continue;
                }
            };
            if background_action_status_bucket(status.kind).is_none() {
                continue;
            }

            let Some(raw_info) = self
                .db
                .get(&job_info_key(&parsed.tenant, &parsed.job_id))
                .await?
            else {
                continue;
            };
            let view = match JobView::new(raw_info) {
                Ok(view) => view,
                Err(e) => {
                    tracing::warn!(
                        shard = %self.name,
                        tenant = %parsed.tenant,
                        job_id = %parsed.job_id,
                        error = %e,
                        "background action queue counter rebuild: failed to decode job info, skipping row"
                    );
                    continue;
                }
            };
            self.apply_background_action_queue_counter_delta(
                &parsed.tenant,
                view.task_group(),
                status.kind,
                &view.metadata(),
                1,
            );
        }

        Ok(())
    }
}

/// Aggregated truth from one walk of the `JOB_STATUS` prefix in a shard's
/// range. Built once per [`JobStoreShard::reconcile_counters`] pass and
/// consumed by both the shard-level and per-tenant reconcilers so we don't
/// scan `JOB_STATUS` twice.
///
/// Memory bound: `per_tenant_status` holds at most `N_tenants × N_status_kinds`
/// entries (status_kind is a small fixed-size enum). For a shard with 100k
/// tenants this is ~500k entries × ~100 bytes ≈ 50 MB — bounded by tenant
/// count, not by job count. Unchanged from the pre-fusion code, which already
/// built the same map inside `reconcile_tenant_status_counters`.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct JobStatusTruth {
    /// Total terminal rows seen — feeds shard `completed_jobs`.
    pub completed_jobs: i64,
    /// Per-(tenant, status_kind) row counts — feeds `tenant_status_counter`.
    /// See struct-level note for the bound.
    pub per_tenant_status: HashMap<(String, String), i64>,
    /// Total in-range rows examined (terminal and non-terminal).
    /// Drives the [`ReconcileSummary::scanned_jobs`] field.
    pub scanned_jobs: u64,
}

/// Result of a single `reconcile_counters` pass.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ReconcileSummary {
    /// Number of `JOB_STATUS` rows scanned.
    pub scanned_jobs: u64,
    /// Number of counters that received a non-zero correction merge, across
    /// every counter kind the pass covers.
    pub corrected: u64,
    /// Number of per-queue requester counters that received a non-zero
    /// correction merge; included in `corrected`.
    pub requester_counters_corrected: u64,
    /// Number of sub-tasks that failed (each has been logged at warn).
    pub failed: u64,
}

/// Counts of what `recount_tenant_requesters` visited and changed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TenantRequesterRecountStats {
    /// Number of queues whose counter was recounted.
    pub queues_scanned: usize,
    /// Number of those queues whose counter received a correction.
    pub queues_corrected: usize,
}

/// Outcome of one walk of the requester counter prefix.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct RequesterReconcileOutcome {
    corrected: u64,
    failed: u64,
}
