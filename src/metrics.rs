//! Prometheus metrics for Silo.
//!
//! This module provides:
//! - Prometheus metrics using the `prometheus` crate
//! - Pre-defined metric instruments for key operations
//! - An HTTP server for the `/metrics` endpoint
//!
//! # Usage
//!
//! Initialize metrics once at startup:
//! ```ignore
//! let metrics = silo::metrics::init()?;
//! ```
//!
//! Then start the metrics server:
//! ```ignore
//! silo::metrics::run_metrics_server(addr, metrics.clone(), factory.clone(), shutdown_rx).await;
//! ```
//!
//! Record metrics in your code:
//! ```ignore
//! metrics.jobs_enqueued.with_label_values(&["0", "default"]).inc();
//! ```

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use axum::{Router, extract::State, http::StatusCode, response::IntoResponse, routing::get};
use prometheus::{
    CounterVec, Encoder, Gauge, GaugeVec, HistogramOpts, HistogramVec, Opts, Registry, TextEncoder,
    core::Collector,
};
use slatedb_common::metrics::{DefaultMetricsRecorder, LATENCY_BOUNDARIES, MetricValue};
use tokio::sync::broadcast;
use tower::{Layer, Service};
use tracing::{debug, error};

use tower_http::compression::{CompressionLayer, CompressionLevel};

use crate::factory::ShardFactory;
use crate::job_store_shard::helpers::now_epoch_ms;
use crate::job_store_shard::{
    BACKGROUND_ACTION_EXPLICIT_QUEUE_KIND, BACKGROUND_ACTION_IMPLICIT_QUEUE_KIND,
    BACKGROUND_ACTION_QUEUE_SIZE_BUCKET, BACKGROUND_ACTION_RUNNING_SIZE_BUCKET,
    BackgroundActionQueueSeries, JobStoreShard,
};

/// Default histogram buckets for request latencies (in seconds)
const LATENCY_BUCKETS: &[f64] = &[
    0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];

/// Histogram buckets for background scan operations (broker scan, lease reaper) in seconds.
/// Concentrated at low values since these typically complete in milliseconds.
const SCAN_DURATION_BUCKETS: &[f64] = &[
    0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0,
];

/// Histogram buckets for job wait times (in seconds) - wider range for queue latency
const WAIT_TIME_BUCKETS: &[f64] = &[
    0.001, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 30.0, 60.0, 300.0, 600.0, 1800.0, 3600.0,
];

/// Histogram buckets for ready-to-start latency (in milliseconds)
const READY_TO_START_LATENCY_MS_BUCKETS: &[f64] = &[
    1.0, 10.0, 50.0, 100.0, 500.0, 1000.0, 5000.0, 10000.0, 30000.0, 60000.0, 300000.0, 600000.0,
    1800000.0, 3600000.0,
];

// SlateDB's `instrumented_object_store::stats` module is `pub(crate)` upstream,
// so we hardcode these names. Once https://github.com/slatedb/slatedb/pull/1628
// lands and we upgrade, replace these with `slatedb::instrumented_object_store::stats::*`.
const OS_REQUEST_COUNT: &str = "slatedb.object_store.request_count";
const OS_ERROR_COUNT: &str = "slatedb.object_store.error_count";
const OS_REQUEST_DURATION_SECONDS: &str = "slatedb.object_store.request_duration_seconds";

// SlateDB's `merge_operator` module is private, so these names are hardcoded.
const MERGE_OPERATOR_OPERANDS: &str = "slatedb.merge_operator_operands";
const MERGE_OPERATOR_PATH_LABEL: &str = "path";
const MERGE_OPERATOR_READ_PATH: &str = "read";

/// Code path that produced a concurrency ticket grant. Becomes the `path`
/// label on `silo_concurrency_tickets_granted_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GrantPath {
    /// Synchronous enqueue path where `try_reserve` finds capacity and a
    /// holder is created right away (no request queue round-trip).
    Immediate,
    /// Async grant scanner or dequeue ticket-request processing path that
    /// drains queued ticket requests as capacity becomes available.
    Scanned,
}

impl GrantPath {
    pub fn as_str(self) -> &'static str {
        match self {
            GrantPath::Immediate => "immediate",
            GrantPath::Scanned => "scanned",
        }
    }
}

/// Which detection branch observed a dispatch-time lease overwrite,
/// recorded as the `source` label on `silo_task_lease_overwrites_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaseOverwriteSource {
    /// A still-live lease record was found by the pre-write point read.
    Stored,
    /// The task id was already leased earlier within the same dequeue
    /// iteration (the lease write is still in the uncommitted batch).
    Batch,
}

impl LeaseOverwriteSource {
    pub fn as_str(self) -> &'static str {
        match self {
            LeaseOverwriteSource::Stored => "stored",
            LeaseOverwriteSource::Batch => "batch",
        }
    }
}

/// Answer of one floating-queue waiter probe on the enqueue path, recorded
/// as the `result` label on `silo_floating_waiter_probes_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FloatingWaiterProbeResult {
    /// The queue's requester counter is positive.
    Waiters,
    /// Nobody is waiting on the queue.
    None,
    /// The probe failed; the enqueue fails with it.
    Error,
}

impl FloatingWaiterProbeResult {
    pub fn as_str(self) -> &'static str {
        match self {
            FloatingWaiterProbeResult::Waiters => "waiters",
            FloatingWaiterProbeResult::None => "none",
            FloatingWaiterProbeResult::Error => "error",
        }
    }
}

/// What became of a request row a grant-scanner pass read by key from below
/// its queue's floor, recorded as the `outcome` label on
/// `silo_concurrency_request_noted_reads_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestNotedReadOutcome {
    /// The pass granted the request.
    Granted,
    /// The row was deleted without a grant.
    Deleted,
    /// The pass read the row and left it in place.
    Left,
    /// No row, and the key was retired.
    Missing,
    /// No row yet, and the key stays noted.
    Pending,
}

impl RequestNotedReadOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            RequestNotedReadOutcome::Granted => "granted",
            RequestNotedReadOutcome::Deleted => "deleted",
            RequestNotedReadOutcome::Left => "left",
            RequestNotedReadOutcome::Missing => "missing",
            RequestNotedReadOutcome::Pending => "pending",
        }
    }
}

/// Result of one periodic full-compaction submission, recorded as the
/// `outcome` label on `silo_periodic_full_compaction_submissions_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactionSubmissionOutcome {
    /// The compaction spec was written for the compactor to pick up.
    Submitted,
    /// Writing the compaction spec failed.
    Failed,
}

impl CompactionSubmissionOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            CompactionSubmissionOutcome::Submitted => "submitted",
            CompactionSubmissionOutcome::Failed => "failed",
        }
    }
}

/// Silo metrics handle containing all metric instruments.
#[derive(Clone)]
pub struct Metrics {
    registry: Arc<Registry>,

    // Job metrics
    jobs_enqueued: CounterVec,
    jobs_dequeued: CounterVec,
    jobs_completed: CounterVec,
    job_attempts: CounterVec,
    job_wait_time: HistogramVec,

    // gRPC metrics
    grpc_requests: CounterVec,
    grpc_request_duration: HistogramVec,
    /// gRPC calls a handler has started and not yet finished, per method.
    /// The counter and histogram above only see a call when it ends, so a
    /// call that hangs is invisible to them until it returns.
    grpc_requests_in_flight: GaugeVec,

    // Query (SQL statement) metrics
    /// Number of SQL statements currently executing, per shard. Bounded by the
    /// per-shard admission-control semaphore.
    query_inflight: GaugeVec,
    /// Statements rejected before execution, per shard and reason
    /// (`concurrency` = admission limit hit, `result_size` = result byte cap hit).
    query_rejected: CounterVec,
    /// Statements whose scan was cancelled before completing, per shard and
    /// reason (`deadline` = statement timeout, `disconnect` = client hung up).
    query_cancelled: CounterVec,
    /// Total index/table keys pulled by streaming scans, per shard. A scan that
    /// stops early (LIMIT reached, deadline fired, stream dropped) stops
    /// advancing this counter — the signal that a query is not running as a zombie.
    query_scanned_keys: CounterVec,
    /// Point-lookup keys requested from job_info/status by query scans, per
    /// shard. Stays flat for index-only scans — the signal that an aggregate
    /// shape rode the index-only path instead of per-row hydration.
    query_point_lookups: CounterVec,
    /// `(segment, priority)` arms opened by status-segmented listing scans,
    /// per shard. Grows by the number of distinct priorities a scan found
    /// (or one per segment when the priority is pinned).
    query_listing_index_arms: CounterVec,

    // Shard/broker metrics
    shards_owned: Gauge,
    /// Shards the desired assignment leaves without an owner, per ring.
    /// Driven by the placement metrics sampler.
    shards_unassigned: GaugeVec,
    coordination_shards_open: Gauge,
    /// When this node last renewed its membership. Driven by the placement
    /// metrics sampler.
    membership_last_renewal_timestamp: Gauge,
    broker_buffer_size: GaugeVec,
    broker_inflight_size: GaugeVec,
    broker_scan_duration: HistogramVec,
    broker_scans_total: CounterVec,
    broker_scan_tasks_read: CounterVec,
    broker_tombstone_count: GaugeVec,
    broker_full_rescans_total: CounterVec,
    broker_full_rescan_inserted_total: CounterVec,
    broker_scan_floor_lag_ms: GaugeVec,
    broker_keyed_reads_total: CounterVec,
    broker_noted_keys: GaugeVec,
    broker_keyed_read_overflows_total: CounterVec,

    // Poll metrics
    polls_total: CounterVec,
    poll_duration: HistogramVec,

    // Lease metrics
    task_leases_active: GaugeVec,
    task_lease_overwrites_total: CounterVec,
    task_lease_duplicate_drops_total: CounterVec,
    ready_to_start_latency_ms: HistogramVec,
    leasable_to_start_latency_ms: HistogramVec,
    lease_reaper_duration: HistogramVec,
    lease_reaper_scans_total: CounterVec,
    lease_reaper_leases_reaped_total: CounterVec,
    lease_reaper_errors_total: CounterVec,
    lease_reaper_due_checks_total: CounterVec,
    lease_reaper_untracked_leases_total: CounterVec,
    lease_reaper_tracked_leases: GaugeVec,

    // Attempt row reads
    job_attempt_reads_total: CounterVec,
    job_attempt_bound_regressions_total: CounterVec,

    // Periodic full compaction
    periodic_full_compaction_submissions_total: CounterVec,

    // Concurrency metrics
    concurrency_tickets_granted: CounterVec,
    concurrency_orphan_holders_purged: CounterVec,
    concurrency_tickets_converted: CounterVec,
    concurrency_grant_precheck_skips: CounterVec,
    concurrency_holders_cache_holders: GaugeVec,
    concurrency_holders_cache_queues: GaugeVec,
    concurrency_holders_cache_hydrated_queues: GaugeVec,
    /// Sum of `|in_memory_holders - durable_holders|` across hydrated queues.
    /// A non-zero value means a reconciler tick observed a drift between the
    /// authoritative durable holder rows and the in-memory `holders` set —
    /// the same signal that, if left to persist, would manifest as a wedge
    /// (the 300/300 production case).
    concurrency_holder_drift: GaugeVec,
    /// Count of `(tenant, queue, task_id)` tuples currently queued for the
    /// per-task_id reconciler (drained on each tick + on `reconcile_notify`).
    /// Steady-state expected to be 0; sustained growth means the reconciler
    /// is stuck (slatedb unavailable, etc.).
    concurrency_reconciliation_pending: GaugeVec,
    /// Wall time of a single `process_grants` invocation (one (tenant, queue))
    /// across all of its passes, including precheck-skipped invocations.
    concurrency_process_grants_duration: HistogramVec,
    /// CONCURRENCY_REQUEST keys walked by a single `process_grants` invocation
    /// across all of its passes.
    concurrency_process_grants_keys_scanned: HistogramVec,
    concurrency_process_grants_total: CounterVec,
    concurrency_process_grants_stale_total: CounterVec,
    concurrency_reconcile_total: CounterVec,
    concurrency_reconcile_duration: HistogramVec,
    /// Sizes of the grant scanner's pending lanes, labeled `lane=hot|cold`.
    concurrency_pending_grants: GaugeVec,
    concurrency_grant_next_hop_skips: CounterVec,
    /// Grant-scanner candidates skipped because their request row was gone
    /// by the time the scanner re-read it.
    concurrency_grant_vanished_requests: CounterVec,
    concurrency_request_floor_lag_ms: HistogramVec,
    concurrency_request_noted_reads: CounterVec,
    concurrency_request_noted_keys: GaugeVec,
    concurrency_request_noted_overflows: CounterVec,
    concurrency_request_floor_rebuild_rows: CounterVec,
    concurrency_request_writes_abandoned: CounterVec,
    /// Floating limit refreshes forced open after the outstanding-refresh flag
    /// was found stale, labelled by `reason`.
    floating_limit_refresh_resets: CounterVec,
    /// Waiter probes run by non-waiter enqueues on floating queues whose
    /// refresh was due, labelled by `result`.
    floating_waiter_probes: CounterVec,
    /// How long each read of a queue's durable requester counter took.
    concurrency_requester_count_read_duration: HistogramVec,
    /// Requester count lookups answered from the last read's value.
    concurrency_requester_count_served_from_memory: CounterVec,

    // SlateDB watcher metrics (driven by Db::subscribe)
    slatedb_durable_seq: GaugeVec,
    slatedb_manifest_revisions: CounterVec,
    slatedb_manifest_last_l0_seq: GaugeVec,
    slatedb_manifest_l0_count: GaugeVec,
    slatedb_manifest_compacted_count: GaugeVec,
    slatedb_manifest_checkpoints_count: GaugeVec,

    /// SlateDB per-shard counters and gauges. Shared with silo-compactor via
    /// the `metric_prefix` constructor argument.
    pub slatedb: SlatedbShardMetrics,

    /// Tokio runtime metrics (worker busy time, queue depths, mean poll time)
    /// driven by a periodic scraper spawned in `main.rs`.
    pub tokio_runtime: crate::tokio_runtime_metrics::TokioRuntimeMetrics,

    /// Jemalloc allocator stats driven by a periodic scraper spawned in `main.rs`.
    #[cfg(unix)]
    pub jemalloc: crate::jemalloc_metrics::JemallocMetrics,
}

/// SlateDB per-shard metric instruments plus the previous-value map needed
/// to translate SlateDB's absolute counters into Prometheus `inc_by(delta)`.
///
/// Registers a fixed set of `<prefix>slatedb_*` counters and gauges against a
/// shared `Registry`. Used by both the silo server (prefix `silo_`) and the
/// silo-compactor binary (prefix `silo_compactor_`) so the same translation
/// logic powers both.
#[derive(Clone)]
pub struct SlatedbShardMetrics {
    // Counters (monotonically increasing in SlateDB)
    get_requests: CounterVec,
    scan_requests: CounterVec,
    write_ops: CounterVec,
    write_batch_count: CounterVec,
    backpressure_count: CounterVec,
    wal_buffer_flushes: CounterVec,
    immutable_memtable_flushes: CounterVec,
    sst_filter_positives: CounterVec,
    sst_filter_negatives: CounterVec,
    sst_filter_false_positives: CounterVec,
    bytes_compacted: CounterVec,
    flush_requests: CounterVec,
    expired_entries_purged_value: CounterVec,
    expired_entries_purged_merge: CounterVec,
    merge_operator_read_operands: CounterVec,

    // Gauges (point-in-time)
    wal_buffer_estimated_bytes: GaugeVec,
    running_compactions: GaugeVec,
    last_compaction_ts_sec: GaugeVec,
    l0_sst_count: GaugeVec,
    total_mem_size_bytes: GaugeVec,

    // Cache counters
    cache_data_block_hit: CounterVec,
    cache_data_block_miss: CounterVec,
    cache_index_hit: CounterVec,
    cache_index_miss: CounterVec,
    cache_filter_hit: CounterVec,
    cache_filter_miss: CounterVec,

    // Object store metrics (per component/store_type/op/api)
    object_store_requests: CounterVec,
    object_store_errors: CounterVec,
    object_store_request_duration: HistogramVec,

    /// Tracks previous SlateDB counter values per (stat_name, shard) for delta computation.
    /// SlateDB exposes counters as absolute values via `stat.get()`, but Prometheus counters
    /// only support `inc_by(delta)`, so we compute deltas between polls.
    #[allow(clippy::type_complexity)]
    prev_values: Arc<Mutex<HashMap<(String, String), f64>>>,

    /// Tracks previous cumulative bucket counts for SlateDB histograms, keyed
    /// the same way as `prev_values`. Needed because the `prometheus` crate
    /// exposes histograms only via `observe(x)`, so we re-observe deltas.
    #[allow(clippy::type_complexity)]
    prev_histogram_buckets: Arc<Mutex<HashMap<(String, String), Vec<u64>>>>,
}

impl Metrics {
    /// Get the prometheus registry.
    pub fn registry(&self) -> &Registry {
        &self.registry
    }

    /// Record a job enqueue event.
    pub fn record_enqueue(&self, shard: &str, tenant: &str) {
        self.jobs_enqueued.with_label_values(&[shard, tenant]).inc();
    }

    /// Record a job dequeue event.
    pub fn record_dequeue(&self, shard: &str, task_group: &str, count: u64) {
        self.jobs_dequeued
            .with_label_values(&[shard, task_group])
            .inc_by(count as f64);
    }

    /// Record a job completion event.
    pub fn record_completion(&self, shard: &str, status: &str) {
        self.jobs_completed
            .with_label_values(&[shard, status])
            .inc();
    }

    /// Record a job attempt starting execution.
    /// `is_retry` should be "true" if attempt_number > 1, "false" otherwise.
    pub fn record_attempt(&self, shard: &str, task_group: &str, is_retry: bool) {
        let is_retry_str = if is_retry { "true" } else { "false" };
        self.job_attempts
            .with_label_values(&[shard, task_group, is_retry_str])
            .inc();
    }

    /// Record job wait time (time from enqueue to dequeue) in seconds.
    pub fn record_job_wait_time(&self, shard: &str, task_group: &str, wait_time_secs: f64) {
        self.job_wait_time
            .with_label_values(&[shard, task_group])
            .observe(wait_time_secs);
    }

    /// Record a gRPC request.
    pub fn record_grpc_request(&self, method: &str, status_code: &str) {
        self.grpc_requests
            .with_label_values(&[method, status_code])
            .inc();
    }

    /// Record gRPC request duration in seconds.
    pub fn record_grpc_duration(&self, method: &str, duration_secs: f64) {
        self.grpc_request_duration
            .with_label_values(&[method])
            .observe(duration_secs);
    }

    /// Count a gRPC call as in flight for `method` until the returned guard is
    /// dropped.
    pub fn grpc_in_flight(&self, method: &str) -> GrpcInFlightGuard {
        let gauge = self.grpc_requests_in_flight.with_label_values(&[method]);
        gauge.inc();
        GrpcInFlightGuard { gauge }
    }

    /// Increment the in-flight statement gauge for a shard.
    pub fn query_inflight_inc(&self, shard: &str) {
        self.query_inflight.with_label_values(&[shard]).inc();
    }

    /// Decrement the in-flight statement gauge for a shard.
    pub fn query_inflight_dec(&self, shard: &str) {
        self.query_inflight.with_label_values(&[shard]).dec();
    }

    /// Record a statement rejected before execution. `reason` is `concurrency`
    /// or `result_size`.
    pub fn record_query_rejected(&self, shard: &str, reason: &str) {
        self.query_rejected
            .with_label_values(&[shard, reason])
            .inc();
    }

    /// Record a statement scan cancelled before completion. `reason` is
    /// `deadline` or `disconnect`.
    pub fn record_query_cancelled(&self, shard: &str, reason: &str) {
        self.query_cancelled
            .with_label_values(&[shard, reason])
            .inc();
    }

    /// Add `n` to the per-shard scanned-keys counter. Called by
    /// `RangeScanCursor` for every chunk of keys it pulls.
    pub fn record_query_scanned_keys(&self, shard: &str, n: u64) {
        self.query_scanned_keys
            .with_label_values(&[shard])
            .inc_by(n as f64);
    }

    /// Read the current scanned-keys counter for a shard. Exposed for tests and
    /// operational assertions that a scan stopped early.
    pub fn query_scanned_keys_value(&self, shard: &str) -> f64 {
        self.query_scanned_keys.with_label_values(&[shard]).get()
    }

    /// Add `n` to the per-shard query point-lookup counter. Called by the jobs
    /// scanner for every batch of keys it requests via point-lookups (whether or
    /// not each key resolves to a live row).
    pub fn record_query_point_lookups(&self, shard: &str, n: u64) {
        self.query_point_lookups
            .with_label_values(&[shard])
            .inc_by(n as f64);
    }

    /// Add `n` to the per-shard counter of `(segment, priority)` arms a
    /// status-segmented listing scan opened, recorded once per scan after the
    /// arms are resolved.
    pub fn record_query_listing_index_arms(&self, shard: &str, n: u64) {
        self.query_listing_index_arms
            .with_label_values(&[shard])
            .inc_by(n as f64);
    }

    /// Read the current listing-index arms counter for a shard.
    pub fn query_listing_index_arms_value(&self, shard: &str) -> f64 {
        self.query_listing_index_arms
            .with_label_values(&[shard])
            .get()
    }

    /// Read the current query point-lookup counter for a shard. Exposed for
    /// tests and operational assertions that a scan stayed on the index-only path.
    pub fn query_point_lookups_value(&self, shard: &str) -> f64 {
        self.query_point_lookups.with_label_values(&[shard]).get()
    }

    /// Update the number of shards owned by this node (from coordinator).
    pub fn set_shards_owned(&self, count: u64) {
        self.shards_owned.set(count as f64);
    }

    /// Update the number of shards on `ring` that the desired assignment
    /// leaves without an owner.
    pub fn set_shards_unassigned(&self, ring: &str, count: u64) {
        self.shards_unassigned
            .with_label_values(&[ring])
            .set(count as f64);
    }

    /// Drop the `silo_shards_unassigned` series for `ring` once no shard on
    /// it is unassigned, so a recovered ring stops being exported rather than
    /// lingering at 0.
    pub fn clear_shards_unassigned(&self, ring: &str) {
        let _ = self.shards_unassigned.remove_label_values(&[ring]);
    }

    /// Update the number of shards currently open in this process.
    pub fn set_coordination_shards_open(&self, count: u64) {
        self.coordination_shards_open.set(count as f64);
    }

    /// Record when this node last renewed its membership, given as a Unix
    /// timestamp in milliseconds.
    pub fn set_membership_last_renewal_timestamp(&self, unix_ms: i64) {
        self.membership_last_renewal_timestamp
            .set(unix_ms as f64 / 1000.0);
    }

    /// Update broker buffer size for a shard and task group.
    pub fn set_broker_buffer_size(&self, shard: &str, task_group: &str, size: u64) {
        self.broker_buffer_size
            .with_label_values(&[shard, task_group])
            .set(size as f64);
    }

    /// Update broker inflight size for a shard and task group.
    pub fn set_broker_inflight_size(&self, shard: &str, task_group: &str, size: u64) {
        self.broker_inflight_size
            .with_label_values(&[shard, task_group])
            .set(size as f64);
    }

    /// Record a SlateDB `DbStatus` snapshot observed via `Db::subscribe`.
    ///
    /// `manifest_changed` should be `true` only when `status.current_manifest`
    /// differs from the previously-observed manifest for this shard, so the
    /// `silo_slatedb_manifest_revisions_total` counter increments once per
    /// distinct manifest revision rather than on every status update.
    pub fn record_db_status(
        &self,
        shard: &str,
        status: &slatedb::DbStatus,
        manifest_changed: bool,
    ) {
        let manifest = &status.current_manifest;
        self.slatedb_durable_seq
            .with_label_values(&[shard])
            .set(status.durable_seq as f64);
        self.slatedb_manifest_last_l0_seq
            .with_label_values(&[shard])
            .set(manifest.last_l0_seq() as f64);
        self.slatedb_manifest_l0_count
            .with_label_values(&[shard])
            .set(manifest.l0().len() as f64);
        self.slatedb_manifest_compacted_count
            .with_label_values(&[shard])
            .set(manifest.compacted().len() as f64);
        self.slatedb_manifest_checkpoints_count
            .with_label_values(&[shard])
            .set(manifest.checkpoints().len() as f64);
        if manifest_changed {
            self.slatedb_manifest_revisions
                .with_label_values(&[shard])
                .inc();
        }
    }

    /// Record broker scan duration in seconds.
    pub fn record_broker_scan_duration(&self, shard: &str, duration_secs: f64) {
        self.broker_scan_duration
            .with_label_values(&[shard])
            .observe(duration_secs);
        self.broker_scans_total.with_label_values(&[shard]).inc();
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record_broker_scan_tasks(
        &self,
        shard: &str,
        task_group: &str,
        inserted: u64,
        skipped_future: u64,
        skipped_inflight: u64,
        skipped_tombstone: u64,
        skipped_already_buffered: u64,
        skipped_defunct: u64,
        revived: u64,
    ) {
        for (outcome, count) in [
            ("inserted", inserted),
            ("skipped_future", skipped_future),
            ("skipped_inflight", skipped_inflight),
            ("skipped_tombstone", skipped_tombstone),
            ("skipped_already_buffered", skipped_already_buffered),
            ("skipped_defunct", skipped_defunct),
            ("revived", revived),
        ] {
            self.broker_scan_tasks_read
                .with_label_values(&[shard, task_group, outcome])
                .inc_by(count as f64);
        }
    }

    /// Record a periodic full-range broker scan (one that ignored the scan
    /// floor) and how many tasks it buffered from below the floor it cleared.
    /// Such a task would not have been read by a floor-bounded scan, which
    /// means a writer of task rows did not tell the broker about it.
    pub fn record_broker_full_rescan(
        &self,
        shard: &str,
        task_group: &str,
        inserted_below_floor: u64,
    ) {
        self.broker_full_rescans_total
            .with_label_values(&[shard, task_group])
            .inc();
        self.broker_full_rescan_inserted_total
            .with_label_values(&[shard, task_group])
            .inc_by(inserted_below_floor as f64);
    }

    /// Record how far behind the current time a broker scan started: the
    /// scan's time minus its scan floor, or 0 for a scan of the whole range.
    pub fn set_broker_scan_floor_lag_ms(&self, shard: &str, task_group: &str, lag_ms: u64) {
        self.broker_scan_floor_lag_ms
            .with_label_values(&[shard, task_group])
            .set(lag_ms as f64);
    }

    /// Record the point reads a broker scan made of task keys noted for
    /// reading by key, by what became of each.
    pub fn record_broker_keyed_reads(
        &self,
        shard: &str,
        task_group: &str,
        counts: &crate::task_broker::KeyedReadCounts,
    ) {
        for (outcome, count) in [
            ("inserted", counts.inserted),
            ("already_buffered", counts.already_buffered),
            ("in_flight", counts.in_flight),
            ("tombstone", counts.tombstone),
            ("defunct", counts.defunct),
            ("missing", counts.missing),
            ("pending", counts.pending),
            ("error", counts.error),
        ] {
            self.broker_keyed_reads_total
                .with_label_values(&[shard, task_group, outcome])
                .inc_by(count as f64);
        }
    }

    /// Update how many task keys a broker holds for reading by key.
    pub fn set_broker_noted_keys(&self, shard: &str, task_group: &str, count: u64) {
        self.broker_noted_keys
            .with_label_values(&[shard, task_group])
            .set(count as f64);
    }

    /// Record a task row that lowered the broker's scan floor because the
    /// keys waiting to be read by key were at their limit.
    pub fn record_broker_keyed_read_overflow(&self, shard: &str, task_group: &str) {
        self.broker_keyed_read_overflows_total
            .with_label_values(&[shard, task_group])
            .inc();
    }

    /// Update the number of ack tombstones for a shard and task group.
    pub fn set_broker_tombstone_count(&self, shard: &str, task_group: &str, count: u64) {
        self.broker_tombstone_count
            .with_label_values(&[shard, task_group])
            .set(count as f64);
    }

    /// Record a poll (lease_tasks call) for a shard/task_group.
    pub fn record_poll(&self, shard: &str, task_group: &str) {
        self.polls_total
            .with_label_values(&[shard, task_group])
            .inc();
    }

    /// Record poll duration (time to service a lease_tasks call for a shard/task_group) in seconds.
    pub fn record_poll_duration(&self, shard: &str, task_group: &str, duration_secs: f64) {
        self.poll_duration
            .with_label_values(&[shard, task_group])
            .observe(duration_secs);
    }

    /// Increment active task leases for a shard/task_group.
    pub fn inc_task_leases_active(&self, shard: &str, task_group: &str) {
        self.task_leases_active
            .with_label_values(&[shard, task_group])
            .inc();
    }

    /// Decrement active task leases for a shard/task_group.
    pub fn dec_task_leases_active(&self, shard: &str, task_group: &str) {
        self.task_leases_active
            .with_label_values(&[shard, task_group])
            .dec();
    }

    /// Record the latency between when a task became ready and when it was first leased, in milliseconds.
    pub fn record_ready_to_start_latency_ms(&self, shard: &str, task_group: &str, latency_ms: f64) {
        self.ready_to_start_latency_ms
            .with_label_values(&[shard, task_group])
            .observe(latency_ms);
    }

    /// Record the time a task spent leasable — eligible for a worker to pick up — before it
    /// was leased, in milliseconds. Excludes time waiting for concurrency tickets or
    /// rate-limit clearance, so unlike `silo_ready_to_start_latency_ms` it only grows when
    /// workers are the bottleneck.
    pub fn record_leasable_to_start_latency_ms(
        &self,
        shard: &str,
        task_group: &str,
        latency_ms: f64,
    ) {
        self.leasable_to_start_latency_ms
            .with_label_values(&[shard, task_group])
            .observe(latency_ms);
    }

    /// Record a lease reaper pass over a shard: how long it took, what it
    /// read, and what it reaped.
    pub fn record_lease_reaper_pass(
        &self,
        shard: &str,
        duration_secs: f64,
        pass: &crate::job_store_shard::LeaseReapPass,
    ) {
        self.lease_reaper_duration
            .with_label_values(&[shard])
            .observe(duration_secs);
        if pass.full_scan {
            self.lease_reaper_scans_total
                .with_label_values(&[shard])
                .inc();
        }
        self.lease_reaper_due_checks_total
            .with_label_values(&[shard])
            .inc_by(pass.checked as f64);
        self.lease_reaper_untracked_leases_total
            .with_label_values(&[shard])
            .inc_by(pass.untracked as f64);
        self.lease_reaper_leases_reaped_total
            .with_label_values(&[shard])
            .inc_by(pass.reaped as f64);
    }

    /// Set the number of leases the lease reaper's index holds for a shard.
    pub fn set_lease_reaper_tracked_leases(&self, shard: &str, count: usize) {
        self.lease_reaper_tracked_leases
            .with_label_values(&[shard])
            .set(count as f64);
    }

    /// Stop exporting a shard's tracked-lease count.
    pub fn clear_lease_reaper_tracked_leases(&self, shard: &str) {
        // `remove_label_values` errs when the series was never set.
        let _ = self
            .lease_reaper_tracked_leases
            .remove_label_values(&[shard]);
    }

    /// Record a RunAttempt dispatch that wrote a lease over a still-live
    /// existing lease.
    pub fn record_task_lease_overwrite(
        &self,
        shard: &str,
        task_group: &str,
        source: LeaseOverwriteSource,
    ) {
        self.task_lease_overwrites_total
            .with_label_values(&[shard, task_group, source.as_str()])
            .inc();
    }

    /// Record a duplicate RunAttempt row dropped at dispatch instead of
    /// delivered. Every drop is also a detection, so the overwrite counter is
    /// incremented alongside this one.
    pub fn record_task_lease_duplicate_drop(
        &self,
        shard: &str,
        task_group: &str,
        source: LeaseOverwriteSource,
    ) {
        self.task_lease_duplicate_drops_total
            .with_label_values(&[shard, task_group, source.as_str()])
            .inc();
    }

    /// Record a lease reaper scan failure.
    pub fn record_lease_reaper_error(&self, shard: &str) {
        self.lease_reaper_errors_total
            .with_label_values(&[shard])
            .inc();
    }

    /// Record one read of a job's attempt rows and where it got them from.
    pub fn record_job_attempt_read(
        &self,
        shard: &str,
        source: crate::job_store_shard::AttemptReadSource,
    ) {
        self.job_attempt_reads_total
            .with_label_values(&[shard, source.as_str()])
            .inc();
    }

    /// Record one status write that carried a lower attempt bound than the
    /// record it replaced.
    pub fn record_job_attempt_bound_regression(&self, shard: &str) {
        self.job_attempt_bound_regressions_total
            .with_label_values(&[shard])
            .inc();
    }

    /// Record one periodic full-compaction submission for `shard`.
    pub fn record_periodic_full_compaction(
        &self,
        shard: &str,
        outcome: CompactionSubmissionOutcome,
    ) {
        self.periodic_full_compaction_submissions_total
            .with_label_values(&[shard, outcome.as_str()])
            .inc();
    }

    /// Record `n` concurrency tickets being granted via `path` on `shard`.
    pub fn record_concurrency_tickets_granted(&self, shard: &str, path: GrantPath, n: u64) {
        if n == 0 {
            return;
        }
        self.concurrency_tickets_granted
            .with_label_values(&[shard, path.as_str()])
            .inc_by(n as f64);
    }

    /// Record `n` orphaned concurrency holders purged on `shard` for `reason`
    /// (an `OrphanReason::as_str` label).
    pub fn record_concurrency_orphan_holders_purged(&self, shard: &str, reason: &str, n: u64) {
        if n == 0 {
            return;
        }
        self.concurrency_orphan_holders_purged
            .with_label_values(&[shard, reason])
            .inc_by(n as f64);
    }

    /// Record `n` at-capacity RequestTicket tasks converted into deferred
    /// concurrency request records at dequeue time on `shard`.
    pub fn record_concurrency_tickets_converted(&self, shard: &str, n: u64) {
        if n == 0 {
            return;
        }
        self.concurrency_tickets_converted
            .with_label_values(&[shard])
            .inc_by(n as f64);
    }

    /// Record a grant-scanner invocation that skipped the request scan
    /// because the queue's known capacity was fully occupied.
    pub fn record_concurrency_grant_precheck_skip(&self, shard: &str) {
        self.concurrency_grant_precheck_skips
            .with_label_values(&[shard])
            .inc();
    }

    /// Update the in-memory concurrency holders cache size gauges for a shard.
    pub fn set_concurrency_holders_cache_stats(
        &self,
        shard: &str,
        stats: crate::concurrency::ConcurrencyCacheStats,
    ) {
        self.concurrency_holders_cache_holders
            .with_label_values(&[shard])
            .set(stats.total_holders as f64);
        self.concurrency_holders_cache_queues
            .with_label_values(&[shard])
            .set(stats.queue_count as f64);
        self.concurrency_holders_cache_hydrated_queues
            .with_label_values(&[shard])
            .set(stats.hydrated_queue_count as f64);
    }

    /// Update the per-shard holder-drift gauge: sum of |in_memory - durable|
    /// holder counts across hydrated queues, computed at the completion of a
    /// full drift pass. Non-zero drift indicates inconsistency between
    /// in-memory and durable holder state — the same signal that, if it
    /// grows, manifests as the production queue wedge. Pair with an alert
    /// that fires if it remains non-zero across multiple scrape intervals.
    pub fn set_concurrency_holder_drift(&self, shard: &str, drift: u64) {
        self.concurrency_holder_drift
            .with_label_values(&[shard])
            .set(drift as f64);
    }

    /// Update the per-shard reconciliation-pending gauge: current size of the
    /// per-task_id reconciliation queue. Published every reconcile tick;
    /// sustained non-zero means the reconciler is stuck.
    pub fn set_concurrency_reconciliation_pending(&self, shard: &str, pending: u64) {
        self.concurrency_reconciliation_pending
            .with_label_values(&[shard])
            .set(pending as f64);
    }

    /// Record one completed `process_grants` invocation: wall time, total
    /// request keys walked across all of its passes, and stale request rows
    /// deleted along the way.
    pub fn record_concurrency_process_grants(
        &self,
        shard: &str,
        duration_s: f64,
        keys_scanned: u64,
        stale_deleted: u64,
    ) {
        self.concurrency_process_grants_total
            .with_label_values(&[shard])
            .inc();
        self.concurrency_process_grants_duration
            .with_label_values(&[shard])
            .observe(duration_s);
        self.concurrency_process_grants_keys_scanned
            .with_label_values(&[shard])
            .observe(keys_scanned as f64);
        if stale_deleted > 0 {
            self.concurrency_process_grants_stale_total
                .with_label_values(&[shard])
                .inc_by(stale_deleted as f64);
        }
    }

    /// Record one completed `reconcile_pending_requests` sweep slice: the
    /// wall time of the counter scan that re-seeds the grant scanner's cold
    /// lane.
    pub fn record_concurrency_reconcile_sweep(&self, shard: &str, duration_s: f64) {
        self.concurrency_reconcile_total
            .with_label_values(&[shard])
            .inc();
        self.concurrency_reconcile_duration
            .with_label_values(&[shard])
            .observe(duration_s);
    }

    /// Update the grant scanner pending-lane size gauges (hot = event-driven
    /// nudges drained fully each iteration; cold = reconciler sweep entries
    /// drained in bounded batches).
    pub fn set_concurrency_pending_grants(&self, shard: &str, hot: usize, cold: usize) {
        self.concurrency_pending_grants
            .with_label_values(&[shard, "hot"])
            .set(hot as f64);
        self.concurrency_pending_grants
            .with_label_values(&[shard, "cold"])
            .set(cold as f64);
    }

    /// Record a grant-scanner candidate deferred because its next concurrency
    /// hop was saturated with a deep requester backlog.
    pub fn record_concurrency_grant_next_hop_skip(&self, shard: &str) {
        self.concurrency_grant_next_hop_skips
            .with_label_values(&[shard])
            .inc();
    }

    /// Record a grant-scanner candidate skipped because its request row was
    /// deleted after the pass began: no grant, no holder, no counter change.
    pub fn record_concurrency_grant_vanished_request(&self, shard: &str) {
        self.concurrency_grant_vanished_requests
            .with_label_values(&[shard])
            .inc();
    }

    /// Record how far behind the present a grant-scanner pass started
    /// reading: the age of its queue's request floor, or zero when it read
    /// from the queue's prefix.
    pub fn record_concurrency_request_floor_lag(&self, shard: &str, lag_ms: u64) {
        self.concurrency_request_floor_lag_ms
            .with_label_values(&[shard])
            .observe(lag_ms as f64);
    }

    /// Record `count` request rows a grant-scanner pass read by key from
    /// below its queue's floor, by what became of them.
    pub fn record_concurrency_request_noted_reads(
        &self,
        shard: &str,
        outcome: RequestNotedReadOutcome,
        count: u64,
    ) {
        if count > 0 {
            self.concurrency_request_noted_reads
                .with_label_values(&[shard, outcome.as_str()])
                .inc_by(count as f64);
        }
    }

    /// Set the number of request keys the shard's queues hold noted.
    pub fn set_concurrency_request_noted_keys(&self, shard: &str, count: usize) {
        self.concurrency_request_noted_keys
            .with_label_values(&[shard])
            .set(count as f64);
    }

    /// Remove the noted-keys gauge of a shard this node has closed.
    pub fn clear_concurrency_request_noted_keys(&self, shard: &str) {
        // `remove_label_values` errs when the series was never set.
        let _ = self
            .concurrency_request_noted_keys
            .remove_label_values(&[shard]);
    }

    /// Record a request row write that lowered its queue's floor because
    /// the queue already held its limit of noted keys.
    pub fn record_concurrency_request_noted_overflow(&self, shard: &str) {
        self.concurrency_request_noted_overflows
            .with_label_values(&[shard])
            .inc();
    }

    /// Record `count` request rows a pass reading from the prefix found
    /// below the floor it dropped with no note for them.
    pub fn record_concurrency_request_floor_rebuild_rows(&self, shard: &str, count: u64) {
        if count > 0 {
            self.concurrency_request_floor_rebuild_rows
                .with_label_values(&[shard])
                .inc_by(count as f64);
        }
    }

    /// Record a request row write whose tracker was dropped before its
    /// batch was confirmed committed.
    pub fn record_concurrency_request_write_abandoned(&self, shard: &str) {
        self.concurrency_request_writes_abandoned
            .with_label_values(&[shard])
            .inc();
    }

    /// Record a floating limit refresh scheduled over an outstanding-refresh
    /// flag that was treated as lost (`reason` = `stale_scheduled`).
    pub fn record_floating_limit_refresh_reset(&self, shard: &str, reason: &str) {
        self.floating_limit_refresh_resets
            .with_label_values(&[shard, reason])
            .inc();
    }

    /// Record one waiter probe run by an enqueue that was not itself a
    /// waiter on a floating queue whose refresh was due.
    pub fn record_floating_waiter_probe(&self, shard: &str, result: FloatingWaiterProbeResult) {
        self.floating_waiter_probes
            .with_label_values(&[shard, result.as_str()])
            .inc();
    }

    /// Record one read of a queue's durable requester counter and how long
    /// it took.
    pub fn record_requester_count_read(&self, shard: &str, duration_s: f64) {
        self.concurrency_requester_count_read_duration
            .with_label_values(&[shard])
            .observe(duration_s);
    }

    /// Record one requester count lookup answered from the last read's
    /// value, without a read of the counter.
    pub fn record_requester_count_served_from_memory(&self, shard: &str) {
        self.concurrency_requester_count_served_from_memory
            .with_label_values(&[shard])
            .inc();
    }

    /// Update SlateDB storage metrics from a shard's StatRegistry.
    ///
    /// Call this periodically (e.g., every second) to sync SlateDB's internal
    /// statistics to Prometheus metrics. Counter-type stats are tracked via deltas
    /// since Prometheus counters only support `inc_by()`, not `set()`.
    pub fn update_slatedb_stats(&self, shard: &str, recorder: &DefaultMetricsRecorder) {
        self.slatedb.update(shard, recorder);
    }
}

impl SlatedbShardMetrics {
    /// Register the full set of SlateDB per-shard counters and gauges against
    /// `registry`. `metric_prefix` is prepended to every metric name so silo
    /// (`silo_`) and silo-compactor (`silo_compactor_`) can coexist on the same
    /// scrape config without collisions.
    pub fn register(registry: &Registry, metric_prefix: &str) -> anyhow::Result<Self> {
        let p = metric_prefix;
        let counter = |name: &str, help: &str| -> anyhow::Result<CounterVec> {
            Ok(register(
                registry,
                CounterVec::new(Opts::new(format!("{p}{name}"), help), &["shard"])?,
            ))
        };
        let gauge = |name: &str, help: &str| -> anyhow::Result<GaugeVec> {
            Ok(register(
                registry,
                GaugeVec::new(Opts::new(format!("{p}{name}"), help), &["shard"])?,
            ))
        };
        let labeled_counter =
            |name: &str, help: &str, labels: &[&str]| -> anyhow::Result<CounterVec> {
                Ok(register(
                    registry,
                    CounterVec::new(Opts::new(format!("{p}{name}"), help), labels)?,
                ))
            };
        let labeled_histogram =
            |name: &str, help: &str, labels: &[&str]| -> anyhow::Result<HistogramVec> {
                Ok(register(
                    registry,
                    HistogramVec::new(
                        HistogramOpts::new(format!("{p}{name}"), help)
                            .buckets(LATENCY_BOUNDARIES.to_vec()),
                        labels,
                    )?,
                ))
            };
        let os_labels: &[&str] = &["shard", "component", "store_type", "op", "api"];

        Ok(Self {
            get_requests: counter(
                "slatedb_get_requests_total",
                "Total number of GET (read) requests to SlateDB",
            )?,
            scan_requests: counter(
                "slatedb_scan_requests_total",
                "Total number of scan (range query) requests to SlateDB",
            )?,
            write_ops: counter(
                "slatedb_write_ops_total",
                "Total number of individual write operations to SlateDB",
            )?,
            write_batch_count: counter(
                "slatedb_write_batch_count_total",
                "Total number of write batches to SlateDB",
            )?,
            backpressure_count: counter(
                "slatedb_backpressure_count_total",
                "Number of times writes were blocked by back-pressure in SlateDB",
            )?,
            wal_buffer_flushes: counter(
                "slatedb_wal_buffer_flushes_total",
                "Total number of WAL buffer flushes in SlateDB",
            )?,
            immutable_memtable_flushes: counter(
                "slatedb_immutable_memtable_flushes_total",
                "Total number of immutable memtable flushes to SSTs in SlateDB",
            )?,
            sst_filter_positives: counter(
                "slatedb_sst_filter_positives_total",
                "Total SST filter true positives (key exists, filter says yes)",
            )?,
            sst_filter_negatives: counter(
                "slatedb_sst_filter_negatives_total",
                "Total SST filter true negatives (key absent, filter says no)",
            )?,
            sst_filter_false_positives: counter(
                "slatedb_sst_filter_false_positives_total",
                "Total SST filter false positives (key absent, but filter said yes)",
            )?,
            bytes_compacted: counter(
                "slatedb_bytes_compacted_total",
                "Total number of bytes compacted by SlateDB compactor",
            )?,
            flush_requests: counter(
                "slatedb_flush_requests_total",
                "Total number of flush requests to SlateDB",
            )?,
            expired_entries_purged_value: counter(
                "slatedb_expired_entries_purged_value_total",
                "Total expired value entries purged (rewritten as tombstones) by the SlateDB RetentionIterator during compaction",
            )?,
            expired_entries_purged_merge: counter(
                "slatedb_expired_entries_purged_merge_total",
                "Total expired merge entries dropped (without a tombstone) by the SlateDB RetentionIterator during compaction",
            )?,
            merge_operator_read_operands: counter(
                "slatedb_merge_operator_read_operands_total",
                "Total merge operands SlateDB folded while serving reads",
            )?,
            wal_buffer_estimated_bytes: gauge(
                "slatedb_wal_buffer_estimated_bytes",
                "Estimated bytes buffered in the SlateDB WAL buffer",
            )?,
            running_compactions: gauge(
                "slatedb_running_compactions",
                "Number of compactions currently running in SlateDB",
            )?,
            last_compaction_ts_sec: gauge(
                "slatedb_last_compaction_ts_seconds",
                "Unix timestamp (seconds) of the last compaction in SlateDB",
            )?,
            l0_sst_count: gauge(
                "slatedb_l0_sst_count",
                "Number of Level-0 SSTs in SlateDB (high values indicate compaction lag)",
            )?,
            total_mem_size_bytes: gauge(
                "slatedb_total_mem_size_bytes",
                "Total memory usage of SlateDB",
            )?,
            cache_data_block_hit: counter(
                "slatedb_cache_data_block_hit_total",
                "Total SlateDB data block cache hits",
            )?,
            cache_data_block_miss: counter(
                "slatedb_cache_data_block_miss_total",
                "Total SlateDB data block cache misses",
            )?,
            cache_index_hit: counter(
                "slatedb_cache_index_hit_total",
                "Total SlateDB index block cache hits",
            )?,
            cache_index_miss: counter(
                "slatedb_cache_index_miss_total",
                "Total SlateDB index block cache misses",
            )?,
            cache_filter_hit: counter(
                "slatedb_cache_filter_hit_total",
                "Total SlateDB bloom filter cache hits",
            )?,
            cache_filter_miss: counter(
                "slatedb_cache_filter_miss_total",
                "Total SlateDB bloom filter cache misses",
            )?,
            object_store_requests: labeled_counter(
                "slatedb_object_store_requests_total",
                "Total SlateDB object-store API calls (per component/store_type/op/api)",
                os_labels,
            )?,
            object_store_errors: labeled_counter(
                "slatedb_object_store_errors_total",
                "Total SlateDB object-store API errors (per component/store_type/op/api)",
                os_labels,
            )?,
            object_store_request_duration: labeled_histogram(
                "slatedb_object_store_request_duration_seconds",
                "SlateDB object-store API call latency (per component/store_type/op/api)",
                os_labels,
            )?,
            prev_values: Arc::new(Mutex::new(HashMap::new())),
            prev_histogram_buckets: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    /// Translate a snapshot of SlateDB's internal counters/gauges into the
    /// registered Prometheus instruments. Counters are converted to deltas
    /// against the previous snapshot since Prometheus counters only support
    /// `inc_by()`.
    #[allow(clippy::type_complexity)]
    pub fn update(&self, shard: &str, recorder: &DefaultMetricsRecorder) {
        // Counter-type stats: monotonically increasing in SlateDB
        // REQUEST_COUNT uses an "op" label to distinguish get/scan/flush
        let labeled_counter_mappings: &[(&str, &[(&str, &str)], &CounterVec)] = &[
            (
                slatedb::db_stats::REQUEST_COUNT,
                &[("op", "get")],
                &self.get_requests,
            ),
            (
                slatedb::db_stats::REQUEST_COUNT,
                &[("op", "scan")],
                &self.scan_requests,
            ),
            (
                slatedb::db_stats::REQUEST_COUNT,
                &[("op", "flush")],
                &self.flush_requests,
            ),
            // RetentionIterator splits the EXPIRED_ENTRIES_PURGED counter by an
            // `entry_type` label; map each value into its own per-shard instrument.
            (
                slatedb::compactor::stats::EXPIRED_ENTRIES_PURGED,
                &[(
                    slatedb::compactor::stats::ENTRY_TYPE_LABEL,
                    slatedb::compactor::stats::ENTRY_TYPE_VALUE,
                )],
                &self.expired_entries_purged_value,
            ),
            (
                slatedb::compactor::stats::EXPIRED_ENTRIES_PURGED,
                &[(
                    slatedb::compactor::stats::ENTRY_TYPE_LABEL,
                    slatedb::compactor::stats::ENTRY_TYPE_MERGE,
                )],
                &self.expired_entries_purged_merge,
            ),
            (
                MERGE_OPERATOR_OPERANDS,
                &[(MERGE_OPERATOR_PATH_LABEL, MERGE_OPERATOR_READ_PATH)],
                &self.merge_operator_read_operands,
            ),
        ];
        let counter_mappings: &[(&str, &CounterVec)] = &[
            (slatedb::db_stats::WRITE_OPS, &self.write_ops),
            (
                slatedb::db_stats::WRITE_BATCH_COUNT,
                &self.write_batch_count,
            ),
            (
                slatedb::db_stats::BACKPRESSURE_COUNT,
                &self.backpressure_count,
            ),
            (
                slatedb::db_stats::WAL_BUFFER_FLUSHES,
                &self.wal_buffer_flushes,
            ),
            (
                slatedb::db_stats::IMMUTABLE_MEMTABLE_FLUSHES,
                &self.immutable_memtable_flushes,
            ),
            (
                slatedb::db_stats::SST_FILTER_POSITIVE_COUNT,
                &self.sst_filter_positives,
            ),
            (
                slatedb::db_stats::SST_FILTER_NEGATIVE_COUNT,
                &self.sst_filter_negatives,
            ),
            (
                slatedb::db_stats::SST_FILTER_FALSE_POSITIVE_COUNT,
                &self.sst_filter_false_positives,
            ),
            (
                slatedb::compactor::stats::BYTES_COMPACTED,
                &self.bytes_compacted,
            ),
        ];

        // Labeled cache counters (ACCESS_COUNT with entry_kind + result labels)
        let labeled_counter_mappings_cache: &[(&str, &[(&str, &str)], &CounterVec)] = &[
            (
                slatedb::db_cache_stats::ACCESS_COUNT,
                &[("entry_kind", "data_block"), ("result", "hit")],
                &self.cache_data_block_hit,
            ),
            (
                slatedb::db_cache_stats::ACCESS_COUNT,
                &[("entry_kind", "data_block"), ("result", "miss")],
                &self.cache_data_block_miss,
            ),
            (
                slatedb::db_cache_stats::ACCESS_COUNT,
                &[("entry_kind", "index"), ("result", "hit")],
                &self.cache_index_hit,
            ),
            (
                slatedb::db_cache_stats::ACCESS_COUNT,
                &[("entry_kind", "index"), ("result", "miss")],
                &self.cache_index_miss,
            ),
            (
                slatedb::db_cache_stats::ACCESS_COUNT,
                &[("entry_kind", "filter"), ("result", "hit")],
                &self.cache_filter_hit,
            ),
            (
                slatedb::db_cache_stats::ACCESS_COUNT,
                &[("entry_kind", "filter"), ("result", "miss")],
                &self.cache_filter_miss,
            ),
        ];

        // Gauge-type stats: point-in-time values
        let gauge_mappings: &[(&str, &GaugeVec)] = &[
            (
                slatedb::db_stats::WAL_BUFFER_ESTIMATED_BYTES,
                &self.wal_buffer_estimated_bytes,
            ),
            (
                slatedb::compactor::stats::RUNNING_COMPACTIONS,
                &self.running_compactions,
            ),
            (
                slatedb::compactor::stats::LAST_COMPACTION_TS_SEC,
                &self.last_compaction_ts_sec,
            ),
            (slatedb::db_stats::L0_SST_COUNT, &self.l0_sst_count),
            (
                slatedb::db_stats::TOTAL_MEM_SIZE_BYTES,
                &self.total_mem_size_bytes,
            ),
        ];

        let snapshot = recorder.snapshot();

        {
            let mut prev_values = self.prev_values.lock().expect("lock poisoned");

            // Helper to extract a numeric value from a metric
            let extract_value = |metric: &slatedb_common::metrics::Metric| -> Option<f64> {
                match &metric.value {
                    MetricValue::Counter(v) => Some(*v as f64),
                    MetricValue::Gauge(v) => Some(*v as f64),
                    MetricValue::UpDownCounter(v) => Some(*v as f64),
                    MetricValue::Histogram { .. } => None,
                }
            };

            // Labeled counters (REQUEST_COUNT with op label, ACCESS_COUNT with entry_kind/result labels)
            for (stat_name, labels, counter) in labeled_counter_mappings
                .iter()
                .chain(labeled_counter_mappings_cache.iter())
            {
                if let Some(metric) = snapshot.by_name_and_labels(stat_name, labels)
                    && let Some(current) = extract_value(metric)
                {
                    // Use stat_name + labels as key to distinguish get/scan/flush
                    let label_suffix = labels
                        .iter()
                        .map(|(k, v)| format!("{k}={v}"))
                        .collect::<Vec<_>>()
                        .join(",");
                    let key = (format!("{stat_name}/{label_suffix}"), shard.to_string());
                    let prev = prev_values.get(&key).copied().unwrap_or(0.0);
                    if current > prev {
                        counter.with_label_values(&[shard]).inc_by(current - prev);
                    }
                    prev_values.insert(key, current);
                }
            }

            // Unlabeled counters
            for (stat_name, counter) in counter_mappings {
                if let Some(metric) = snapshot.by_name(stat_name).first()
                    && let Some(current) = extract_value(metric)
                {
                    let key = (stat_name.to_string(), shard.to_string());
                    let prev = prev_values.get(&key).copied().unwrap_or(0.0);
                    if current > prev {
                        counter.with_label_values(&[shard]).inc_by(current - prev);
                    }
                    prev_values.insert(key, current);
                }
            }
        }

        for (stat_name, gauge) in gauge_mappings {
            if let Some(metric) = snapshot.by_name(stat_name).first() {
                let value = match &metric.value {
                    MetricValue::Counter(v) => *v as f64,
                    MetricValue::Gauge(v) => *v as f64,
                    MetricValue::UpDownCounter(v) => *v as f64,
                    MetricValue::Histogram { .. } => continue,
                };
                gauge.with_label_values(&[shard]).set(value);
            }
        }

        // Object-store metrics: variable label sets (component/store_type/op/api).
        // Counters use the same delta-vs-previous trick as the rest of `update`;
        // the histogram is delta-translated bucket-by-bucket through `observe()`
        // since the `prometheus` crate has no public bucket-counter API.
        {
            let mut prev_values = self.prev_values.lock().expect("lock poisoned");
            let mut prev_histogram_buckets =
                self.prev_histogram_buckets.lock().expect("lock poisoned");

            for (stat_name, counter_vec) in [
                (OS_REQUEST_COUNT, &self.object_store_requests),
                (OS_ERROR_COUNT, &self.object_store_errors),
            ] {
                for metric in snapshot.by_name(stat_name) {
                    let current = match metric.value {
                        MetricValue::Counter(v) => v as f64,
                        _ => continue,
                    };
                    let vals = os_label_values(&metric.labels);
                    let key = (os_prev_key(stat_name, &vals), shard.to_string());
                    let prev = prev_values.get(&key).copied().unwrap_or(0.0);
                    if current > prev {
                        counter_vec
                            .with_label_values(&[shard, &vals[0], &vals[1], &vals[2], &vals[3]])
                            .inc_by(current - prev);
                    }
                    prev_values.insert(key, current);
                }
            }

            for metric in snapshot.by_name(OS_REQUEST_DURATION_SECONDS) {
                let (boundaries, bucket_counts) = match &metric.value {
                    MetricValue::Histogram {
                        boundaries,
                        bucket_counts,
                        ..
                    } => (boundaries, bucket_counts),
                    _ => continue,
                };
                let vals = os_label_values(&metric.labels);
                let key = (
                    os_prev_key(OS_REQUEST_DURATION_SECONDS, &vals),
                    shard.to_string(),
                );
                let prev = prev_histogram_buckets
                    .get(&key)
                    .cloned()
                    .unwrap_or_default();
                let prom_histogram = self
                    .object_store_request_duration
                    .with_label_values(&[shard, &vals[0], &vals[1], &vals[2], &vals[3]]);
                for (i, &current_count) in bucket_counts.iter().enumerate() {
                    let prev_count = prev.get(i).copied().unwrap_or(0);
                    let delta = current_count.saturating_sub(prev_count);
                    if delta == 0 {
                        continue;
                    }
                    let observe_value = value_for_bucket(boundaries, i);
                    for _ in 0..delta {
                        prom_histogram.observe(observe_value);
                    }
                }
                prev_histogram_buckets.insert(key, bucket_counts.clone());
            }
        }
    }
}

/// Pull the four object-store label values out of a `slatedb_common` metric's
/// labels, in the order our Prometheus instrument expects them.
fn os_label_values(labels: &[(String, String)]) -> [String; 4] {
    let lookup = |key: &str| {
        labels
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.clone())
            .unwrap_or_default()
    };
    [
        lookup("component"),
        lookup("store_type"),
        lookup("op"),
        lookup("api"),
    ]
}

/// Build a stable key for tracking previous values across polls for an
/// object-store series.
fn os_prev_key(stat_name: &str, vals: &[String; 4]) -> String {
    format!(
        "{stat_name}/component={},store_type={},op={},api={}",
        vals[0], vals[1], vals[2], vals[3]
    )
}

/// Pick a value strictly inside histogram bucket `idx` for both SlateDB's `<`
/// bucketing semantics and Prometheus's `<=` semantics, given the bucket
/// boundary list. SlateDB's `bucket_counts` has length `boundaries.len() + 1`
/// (the last entry being the overflow bucket).
fn value_for_bucket(boundaries: &[f64], idx: usize) -> f64 {
    if boundaries.is_empty() {
        return 0.0;
    }
    if idx == 0 {
        boundaries[0] / 2.0
    } else if idx < boundaries.len() {
        (boundaries[idx - 1] + boundaries[idx]) / 2.0
    } else {
        boundaries[boundaries.len() - 1] * 1.5
    }
}

/// Helper to register a metric, logging on failure.
fn register<C: Collector + Clone + 'static>(registry: &Registry, metric: C) -> C {
    if let Err(e) = registry.register(Box::new(metric.clone())) {
        // Log but don't fail - metric may already be registered
        tracing::warn!(error = %e, "failed to register metric");
    }
    metric
}

/// How often the placement sampler (`crate::placement_metrics`) reads the
/// coordinator. Bounds the staleness of `silo_shards_owned` and
/// `silo_shards_unassigned`; both HELP texts quote this value.
pub const PLACEMENT_SAMPLE_INTERVAL: Duration = Duration::from_secs(5);

/// Initialize the metrics system with a Prometheus registry.
///
/// Returns a `Metrics` handle that can be cloned and passed to components.
pub fn init() -> anyhow::Result<Metrics> {
    let registry = Registry::new();

    // Process-level metrics (RSS, VSZ, FDs, CPU). Linux-only because the
    // prometheus crate's ProcessCollector reads /proc.
    #[cfg(target_os = "linux")]
    {
        let pc = prometheus::process_collector::ProcessCollector::for_self();
        if let Err(e) = registry.register(Box::new(pc)) {
            tracing::warn!(error = %e, "failed to register process collector");
        }
    }

    // Job metrics
    let jobs_enqueued = register(
        &registry,
        CounterVec::new(
            Opts::new("silo_jobs_enqueued_total", "Total number of jobs enqueued"),
            &["shard", "tenant"],
        )?,
    );

    let jobs_dequeued = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_jobs_dequeued_total",
                "Total number of tasks dequeued for execution",
            ),
            &["shard", "task_group"],
        )?,
    );

    let jobs_completed = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_jobs_completed_total",
                "Total number of jobs completed (succeeded, failed, cancelled)",
            ),
            &["shard", "status"],
        )?,
    );

    let job_attempts = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_job_attempts_total",
                "Total number of job attempts started",
            ),
            &["shard", "task_group", "is_retry"],
        )?,
    );

    let job_wait_time = register(
        &registry,
        HistogramVec::new(
            HistogramOpts::new(
                "silo_job_wait_time_seconds",
                "Time jobs spent waiting in queue before being dequeued (enqueue to dequeue)",
            )
            .buckets(WAIT_TIME_BUCKETS.to_vec()),
            &["shard", "task_group"],
        )?,
    );
    // gRPC metrics
    let grpc_requests = register(
        &registry,
        CounterVec::new(
            Opts::new("silo_grpc_requests_total", "Total number of gRPC requests"),
            &["method", "status"],
        )?,
    );

    let grpc_request_duration = register(
        &registry,
        HistogramVec::new(
            HistogramOpts::new(
                "silo_grpc_request_duration_seconds",
                "gRPC request duration in seconds",
            )
            .buckets(LATENCY_BUCKETS.to_vec()),
            &["method"],
        )?,
    );

    let grpc_requests_in_flight = register(
        &registry,
        GaugeVec::new(
            Opts::new(
                "silo_grpc_requests_in_flight",
                "Number of gRPC requests currently being handled",
            ),
            &["method"],
        )?,
    );

    // Query (SQL statement) metrics
    let query_inflight = register(
        &registry,
        GaugeVec::new(
            Opts::new(
                "silo_query_inflight",
                "Number of SQL statements currently executing per shard",
            ),
            &["shard"],
        )?,
    );
    let query_rejected = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_query_rejected_total",
                "SQL statements rejected before execution (reason: concurrency|result_size)",
            ),
            &["shard", "reason"],
        )?,
    );
    let query_cancelled = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_query_cancelled_total",
                "SQL statement scans cancelled before completing (reason: deadline|disconnect)",
            ),
            &["shard", "reason"],
        )?,
    );
    let query_listing_index_arms = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_query_listing_index_arms_total",
                "Segment/priority arms opened by status-segmented listing scans per shard",
            ),
            &["shard"],
        )?,
    );
    let query_scanned_keys = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_query_scanned_keys_total",
                "Total index/table keys pulled by streaming query scans per shard",
            ),
            &["shard"],
        )?,
    );
    let query_point_lookups = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_query_point_lookups_total",
                "Point-lookup keys requested from job_info/status by query scans per shard",
            ),
            &["shard"],
        )?,
    );

    // Shard/broker metrics
    let shards_owned = register(
        &registry,
        Gauge::new(
            "silo_shards_owned",
            format!(
                "Number of shards this node owns (acquired from the coordinator and opened); \
                 sampled every {}s, which bounds staleness",
                PLACEMENT_SAMPLE_INTERVAL.as_secs()
            ),
        )?,
    );

    let shards_unassigned = register(
        &registry,
        GaugeVec::new(
            Opts::new(
                "silo_shards_unassigned",
                format!(
                    "Number of shards on each placement ring (label `ring`, the default ring \
                     labelled `default`) that the desired assignment leaves without an owner \
                     because no current member is eligible for that ring -- this reflects \
                     desired assignment, not acquisition state; sampled every {}s, which \
                     bounds staleness",
                    PLACEMENT_SAMPLE_INTERVAL.as_secs()
                ),
            ),
            &["ring"],
        )?,
    );

    let coordination_shards_open = register(
        &registry,
        Gauge::new(
            "silo_coordination_shards_open",
            "Number of shards currently open in this process",
        )?,
    );

    let membership_last_renewal_timestamp = register(
        &registry,
        Gauge::new(
            "silo_coordination_membership_last_renewal_timestamp_seconds",
            format!(
                "Unix time of this node's last successful membership lease renewal, 0 until \
                 one is recorded (never, with no coordination backend). Other nodes drop \
                 a member whose lease goes a full TTL without a renewal, so \
                 `time()` minus this value approaching the lease TTL means the node is \
                 about to lose its membership; sampled every {}s, which bounds staleness",
                PLACEMENT_SAMPLE_INTERVAL.as_secs()
            ),
        )?,
    );

    let broker_buffer_size = register(
        &registry,
        GaugeVec::new(
            Opts::new(
                "silo_broker_buffer_size",
                "Number of tasks in the broker buffer",
            ),
            &["shard", "task_group"],
        )?,
    );

    let broker_inflight_size = register(
        &registry,
        GaugeVec::new(
            Opts::new(
                "silo_broker_inflight_size",
                "Number of tasks currently in-flight (claimed but not durably leased)",
            ),
            &["shard", "task_group"],
        )?,
    );

    let broker_scan_duration = register(
        &registry,
        HistogramVec::new(
            HistogramOpts::new(
                "silo_broker_scan_duration_seconds",
                "Duration of broker task scanning operations",
            )
            .buckets(SCAN_DURATION_BUCKETS.to_vec()),
            &["shard"],
        )?,
    );

    let broker_scans_total = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_broker_scans_total",
                "Total number of broker task scan operations",
            ),
            &["shard"],
        )?,
    );

    let broker_scan_tasks_read = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_broker_scan_tasks_read_total",
                "Total tasks read during broker scans, broken down by outcome",
            ),
            &["shard", "task_group", "outcome"],
        )?,
    );

    let broker_tombstone_count = register(
        &registry,
        GaugeVec::new(
            Opts::new(
                "silo_broker_tombstone_count",
                "Number of ack tombstones held by the broker",
            ),
            &["shard", "task_group"],
        )?,
    );

    let broker_full_rescans_total = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_broker_full_rescans_total",
                "Broker scans that read the whole task group range instead of starting at the scan floor",
            ),
            &["shard", "task_group"],
        )?,
    );

    let broker_full_rescan_inserted_total = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_broker_full_rescan_inserted_total",
                "Tasks buffered by full-range broker scans from below the scan floor they cleared; non-zero means a task row was written without telling the broker",
            ),
            &["shard", "task_group"],
        )?,
    );

    let broker_scan_floor_lag_ms = register(
        &registry,
        GaugeVec::new(
            Opts::new(
                "silo_broker_scan_floor_lag_ms",
                "How far behind the current time the last broker scan started reading, in milliseconds: the scan's time minus its scan floor, 0 for a scan of the whole range. A scan steps over every task row and tombstone between its floor and the current time",
            ),
            &["shard", "task_group"],
        )?,
    );

    let broker_keyed_reads_total = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_broker_keyed_reads_total",
                "Point reads broker scans made of task keys noted for reading by key, broken down by outcome",
            ),
            &["shard", "task_group", "outcome"],
        )?,
    );

    let broker_noted_keys = register(
        &registry,
        GaugeVec::new(
            Opts::new(
                "silo_broker_noted_keys",
                "Number of task keys the broker holds for reading by key, as of its last scan",
            ),
            &["shard", "task_group"],
        )?,
    );

    let broker_keyed_read_overflows_total = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_broker_keyed_read_overflows_total",
                "Task rows that lowered the broker's scan floor because the keys waiting to be read by key were at their limit",
            ),
            &["shard", "task_group"],
        )?,
    );

    // Poll metrics
    let polls_total = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_polls_total",
                "Total number of lease_tasks polls received per shard/task_group",
            ),
            &["shard", "task_group"],
        )?,
    );

    let poll_duration = register(
        &registry,
        HistogramVec::new(
            HistogramOpts::new(
                "silo_poll_duration_seconds",
                "Duration of lease_tasks poll per shard/task_group in seconds",
            )
            .buckets(LATENCY_BUCKETS.to_vec()),
            &["shard", "task_group"],
        )?,
    );

    // Lease metrics
    let task_leases_active = register(
        &registry,
        GaugeVec::new(
            Opts::new(
                "silo_task_leases_active",
                "Number of active task leases (tasks currently leased to workers)",
            ),
            &["shard", "task_group"],
        )?,
    );

    let task_lease_overwrites_total = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_task_lease_overwrites_total",
                "Number of RunAttempt dispatches that found a still-live existing lease for the task id (double-dispatch detector, counted whether the dispatch overwrote or dropped); source is \"stored\" for a lease found in the DB and \"batch\" for a repeat within one dequeue iteration",
            ),
            &["shard", "task_group", "source"],
        )?,
    );

    let task_lease_duplicate_drops_total = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_task_lease_duplicate_drops_total",
                "Number of duplicate RunAttempt rows dropped at dispatch instead of delivered (a durably present row whose task id is live-leased by another worker, or a repeat within one dequeue iteration); every drop also increments silo_task_lease_overwrites_total",
            ),
            &["shard", "task_group", "source"],
        )?,
    );

    let ready_to_start_latency_ms = register(
        &registry,
        HistogramVec::new(
            HistogramOpts::new(
                "silo_ready_to_start_latency_ms",
                "Latency between when a task became ready and when it was first leased (in milliseconds)",
            )
            .buckets(READY_TO_START_LATENCY_MS_BUCKETS.to_vec()),
            &["shard", "task_group"],
        )?,
    );

    let leasable_to_start_latency_ms = register(
        &registry,
        HistogramVec::new(
            HistogramOpts::new(
                "silo_leasable_to_start_latency_ms",
                "Time a task spent leasable (eligible for a worker to pick up) before it was leased, in milliseconds — excludes waits for concurrency tickets or rate-limit clearance",
            )
            .buckets(READY_TO_START_LATENCY_MS_BUCKETS.to_vec()),
            &["shard", "task_group"],
        )?,
    );

    let lease_reaper_duration = register(
        &registry,
        HistogramVec::new(
            HistogramOpts::new(
                "silo_lease_reaper_duration_seconds",
                "Duration of lease reaper passes that read lease rows: due leases by key, or the whole lease range on a full scan",
            )
            .buckets(SCAN_DURATION_BUCKETS.to_vec()),
            &["shard"],
        )?,
    );

    let lease_reaper_scans_total = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_lease_reaper_scans_total",
                "Total number of lease reaper passes that scanned a shard's whole lease range",
            ),
            &["shard"],
        )?,
    );

    let lease_reaper_leases_reaped_total = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_lease_reaper_leases_reaped_total",
                "Total number of expired leases reaped",
            ),
            &["shard"],
        )?,
    );

    let lease_reaper_errors_total = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_lease_reaper_errors_total",
                "Total number of expired lease reaper scan failures",
            ),
            &["shard"],
        )?,
    );

    let lease_reaper_due_checks_total = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_lease_reaper_due_checks_total",
                "Lease rows the lease reaper read by key because its in-memory index reported them due",
            ),
            &["shard"],
        )?,
    );

    let job_attempt_reads_total = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_job_attempt_reads_total",
                "Reads of a job's attempt rows, by source: keys (point reads of the job's attempt keys) or scan (a scan of the job's attempt prefix)",
            ),
            &["shard", "source"],
        )?,
    );

    let job_attempt_bound_regressions_total = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_job_attempt_bound_regressions_total",
                "Status writes that carried a lower attempt bound than the record they replaced; the stored bound is kept",
            ),
            &["shard"],
        )?,
    );

    let lease_reaper_untracked_leases_total = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_lease_reaper_untracked_leases_total",
                "Leases a periodic scan of the whole lease range found that the lease reaper's in-memory index did not hold",
            ),
            &["shard"],
        )?,
    );

    let lease_reaper_tracked_leases = register(
        &registry,
        GaugeVec::new(
            Opts::new(
                "silo_lease_reaper_tracked_leases",
                "Number of leases held in the lease reaper's in-memory index",
            ),
            &["shard"],
        )?,
    );

    let periodic_full_compaction_submissions_total = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_periodic_full_compaction_submissions_total",
                "Total periodic full-compaction submissions per shard, by outcome (submitted, failed)",
            ),
            &["shard", "outcome"],
        )?,
    );

    // Concurrency metrics
    let concurrency_tickets_granted = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_concurrency_tickets_granted_total",
                "Total number of concurrency tickets granted, labelled by shard and grant path",
            ),
            &["shard", "path"],
        )?,
    );

    let concurrency_orphan_holders_purged = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_concurrency_orphan_holders_purged_total",
                "Total number of orphaned concurrency holders purged by the periodic sweep, labelled by shard and reason",
            ),
            &["shard", "reason"],
        )?,
    );

    let concurrency_tickets_converted = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_concurrency_tickets_converted_total",
                "Total number of at-capacity RequestTicket tasks converted into deferred concurrency request records at dequeue time",
            ),
            &["shard"],
        )?,
    );

    let concurrency_grant_precheck_skips = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_concurrency_grant_precheck_skips_total",
                "Total number of grant-scanner invocations skipped because the queue's known capacity had zero free slots",
            ),
            &["shard"],
        )?,
    );

    let concurrency_holders_cache_holders = register(
        &registry,
        GaugeVec::new(
            Opts::new(
                "silo_concurrency_holders_cache_holders",
                "Total number of holder entries in the in-memory concurrency holders cache",
            ),
            &["shard"],
        )?,
    );

    let concurrency_holders_cache_queues = register(
        &registry,
        GaugeVec::new(
            Opts::new(
                "silo_concurrency_holders_cache_queues",
                "Number of (tenant, queue) pairs tracked in the in-memory concurrency holders cache",
            ),
            &["shard"],
        )?,
    );

    let concurrency_holders_cache_hydrated_queues = register(
        &registry,
        GaugeVec::new(
            Opts::new(
                "silo_concurrency_holders_cache_hydrated_queues",
                "Number of (tenant, queue) pairs hydrated from durable storage into the concurrency holders cache",
            ),
            &["shard"],
        )?,
    );

    let concurrency_holder_drift = register(
        &registry,
        GaugeVec::new(
            Opts::new(
                "silo_concurrency_holder_drift",
                "Per-shard sum of |in_memory - durable| holder counts across hydrated queues, observed at the last reconciler tick. Non-zero = drift the reconciler will release; sustained non-zero means the reconciler is stuck.",
            ),
            &["shard"],
        )?,
    );

    let concurrency_reconciliation_pending = register(
        &registry,
        GaugeVec::new(
            Opts::new(
                "silo_concurrency_reconciliation_pending",
                "Number of (tenant, queue, task_id) tuples awaiting per-task_id reconciliation against durable holder rows. Steady-state expected 0; sustained > 0 means the reconciler is wedged.",
            ),
            &["shard"],
        )?,
    );

    let concurrency_process_grants_duration = register(
        &registry,
        HistogramVec::new(
            HistogramOpts::new(
                "silo_concurrency_process_grants_duration_seconds",
                "Wall time of a single process_grants invocation (one (tenant, queue)) across all of its passes, including precheck-skipped invocations",
            )
            .buckets(SCAN_DURATION_BUCKETS.to_vec()),
            &["shard"],
        )?,
    );

    let concurrency_process_grants_keys_scanned = register(
        &registry,
        HistogramVec::new(
            HistogramOpts::new(
                "silo_concurrency_process_grants_keys_scanned",
                "Number of CONCURRENCY_REQUEST keys read by a single process_grants invocation across all passes",
            )
            .buckets(vec![1.0, 4.0, 16.0, 64.0, 256.0, 1024.0, 4096.0, 16384.0]),
            &["shard"],
        )?,
    );

    let concurrency_process_grants_total = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_concurrency_process_grants_total",
                "Total process_grants invocations per shard (each invocation drains pending requests for a single (tenant, queue))",
            ),
            &["shard"],
        )?,
    );

    let concurrency_process_grants_stale_total = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_concurrency_process_grants_stale_total",
                "Total request rows deleted by process_grants for being malformed, of unknown variant, or for a non-current job attempt",
            ),
            &["shard"],
        )?,
    );

    let concurrency_reconcile_total = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_concurrency_reconcile_total",
                "Total reconcile_pending_requests sweep slices completed per shard",
            ),
            &["shard"],
        )?,
    );

    let concurrency_reconcile_duration = register(
        &registry,
        HistogramVec::new(
            HistogramOpts::new(
                "silo_concurrency_reconcile_duration_seconds",
                "Wall time of a reconcile_pending_requests sweep slice per shard",
            )
            .buckets(SCAN_DURATION_BUCKETS.to_vec()),
            &["shard"],
        )?,
    );

    let concurrency_pending_grants = register(
        &registry,
        GaugeVec::new(
            Opts::new(
                "silo_concurrency_pending_grants",
                "Number of (tenant, queue) entries pending in the grant scanner's lanes: lane=hot (event-driven nudges, drained fully each iteration) vs lane=cold (reconciler sweep entries, drained in bounded batches)",
            ),
            &["shard", "lane"],
        )?,
    );

    let concurrency_grant_next_hop_skips = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_concurrency_grant_next_hop_skips_total",
                "Grant-scanner candidates deferred because their next concurrency hop was saturated with a deep requester backlog",
            ),
            &["shard"],
        )?,
    );

    let concurrency_grant_vanished_requests = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_concurrency_grant_vanished_requests_total",
                "Grant-scanner candidates skipped without a grant or a requester counter change because their request row was deleted after the pass began",
            ),
            &["shard"],
        )?,
    );

    let concurrency_request_floor_lag_ms = register(
        &registry,
        HistogramVec::new(
            HistogramOpts::new(
                "silo_concurrency_request_floor_lag_ms",
                "For each grant-scanner pass that reads request rows, how far in the past (ms) the request floor it started from lies; 0 when it read from the queue's prefix",
            )
            .buckets(vec![
                0.0,
                1_000.0,
                10_000.0,
                60_000.0,
                600_000.0,
                3_600_000.0,
                21_600_000.0,
                86_400_000.0,
            ]),
            &["shard"],
        )?,
    );

    let concurrency_request_noted_reads = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_concurrency_request_noted_reads_total",
                "Request rows grant-scanner passes read by key from below a queue's request floor, by outcome: granted, deleted, left (in place), missing (no row, key retired), pending (no row yet, key kept)",
            ),
            &["shard", "outcome"],
        )?,
    );

    let concurrency_request_noted_keys = register(
        &registry,
        GaugeVec::new(
            Opts::new(
                "silo_concurrency_request_noted_keys",
                "Request keys the shard's concurrency queues hold noted: rows below a request floor, and rows whose write has not settled",
            ),
            &["shard"],
        )?,
    );

    let concurrency_request_noted_overflows = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_concurrency_request_noted_overflows_total",
                "Request row writes that lowered a queue's request floor because the queue already held grant_scanner_request_noted_max_keys noted keys",
            ),
            &["shard"],
        )?,
    );

    let concurrency_request_floor_rebuild_rows = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_concurrency_request_floor_rebuild_rows_total",
                "Request rows a pass reading from the queue's prefix found below the request floor it dropped with no note for them; should stay at zero",
            ),
            &["shard"],
        )?,
    );

    let concurrency_request_writes_abandoned = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_concurrency_request_writes_abandoned_total",
                "Request row writes whose batch was not confirmed committed: it failed, was retried under a new key, or its future was dropped",
            ),
            &["shard"],
        )?,
    );

    let floating_limit_refresh_resets = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_floating_limit_refresh_reset_total",
                "Floating limit refresh tasks scheduled over an outstanding-refresh flag that was treated as lost, by reason",
            ),
            &["shard", "reason"],
        )?,
    );

    let floating_waiter_probes = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_floating_waiter_probes_total",
                "Waiter probes run by non-waiter enqueues on floating queues whose refresh was due, by result",
            ),
            &["shard", "result"],
        )?,
    );

    let concurrency_requester_count_read_duration = register(
        &registry,
        HistogramVec::new(
            HistogramOpts::new(
                "silo_concurrency_requester_count_read_duration_seconds",
                "Wall time of each read of a concurrency queue's durable requester counter per shard",
            )
            .buckets(SCAN_DURATION_BUCKETS.to_vec()),
            &["shard"],
        )?,
    );

    let concurrency_requester_count_served_from_memory = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_concurrency_requester_count_served_from_memory_total",
                "Requester count lookups answered from the last read's value without reading the durable counter",
            ),
            &["shard"],
        )?,
    );

    // SlateDB watcher metrics (driven by Db::subscribe)
    let slatedb_durable_seq = register(
        &registry,
        GaugeVec::new(
            Opts::new(
                "silo_slatedb_durable_seq",
                "SlateDB durable sequence number from Db::subscribe (last seq persisted to object storage)",
            ),
            &["shard"],
        )?,
    );

    let slatedb_manifest_revisions = register(
        &registry,
        CounterVec::new(
            Opts::new(
                "silo_slatedb_manifest_revisions_total",
                "Number of distinct SlateDB manifest revisions observed via Db::subscribe",
            ),
            &["shard"],
        )?,
    );

    let slatedb_manifest_last_l0_seq = register(
        &registry,
        GaugeVec::new(
            Opts::new(
                "silo_slatedb_manifest_last_l0_seq",
                "last_l0_seq field of the current SlateDB manifest",
            ),
            &["shard"],
        )?,
    );

    let slatedb_manifest_l0_count = register(
        &registry,
        GaugeVec::new(
            Opts::new(
                "silo_slatedb_manifest_l0_count",
                "Number of L0 SSTs in the current SlateDB manifest",
            ),
            &["shard"],
        )?,
    );

    let slatedb_manifest_compacted_count = register(
        &registry,
        GaugeVec::new(
            Opts::new(
                "silo_slatedb_manifest_compacted_count",
                "Number of compacted sorted runs in the current SlateDB manifest",
            ),
            &["shard"],
        )?,
    );

    let slatedb_manifest_checkpoints_count = register(
        &registry,
        GaugeVec::new(
            Opts::new(
                "silo_slatedb_manifest_checkpoints_count",
                "Number of active checkpoints in the current SlateDB manifest",
            ),
            &["shard"],
        )?,
    );

    let slatedb = SlatedbShardMetrics::register(&registry, "silo_")?;
    let tokio_runtime = crate::tokio_runtime_metrics::TokioRuntimeMetrics::register(&registry)?;
    #[cfg(unix)]
    let jemalloc = crate::jemalloc_metrics::JemallocMetrics::register(&registry)?;

    Ok(Metrics {
        registry: Arc::new(registry),
        jobs_enqueued,
        jobs_dequeued,
        jobs_completed,
        job_attempts,
        job_wait_time,
        grpc_requests,
        grpc_request_duration,
        grpc_requests_in_flight,
        query_inflight,
        query_rejected,
        query_cancelled,
        query_scanned_keys,
        query_point_lookups,
        query_listing_index_arms,
        shards_owned,
        shards_unassigned,
        coordination_shards_open,
        membership_last_renewal_timestamp,
        broker_buffer_size,
        broker_inflight_size,
        broker_scan_duration,
        broker_scans_total,
        broker_scan_tasks_read,
        broker_tombstone_count,
        broker_full_rescans_total,
        broker_full_rescan_inserted_total,
        broker_scan_floor_lag_ms,
        broker_keyed_reads_total,
        broker_noted_keys,
        broker_keyed_read_overflows_total,
        polls_total,
        poll_duration,
        task_leases_active,
        task_lease_overwrites_total,
        task_lease_duplicate_drops_total,
        ready_to_start_latency_ms,
        leasable_to_start_latency_ms,
        lease_reaper_duration,
        lease_reaper_scans_total,
        lease_reaper_leases_reaped_total,
        lease_reaper_errors_total,
        lease_reaper_due_checks_total,
        lease_reaper_untracked_leases_total,
        lease_reaper_tracked_leases,
        job_attempt_reads_total,
        job_attempt_bound_regressions_total,
        periodic_full_compaction_submissions_total,
        concurrency_tickets_granted,
        concurrency_orphan_holders_purged,
        concurrency_tickets_converted,
        concurrency_grant_precheck_skips,
        concurrency_holders_cache_holders,
        concurrency_holders_cache_queues,
        concurrency_holders_cache_hydrated_queues,
        concurrency_holder_drift,
        concurrency_reconciliation_pending,
        concurrency_process_grants_duration,
        concurrency_process_grants_keys_scanned,
        concurrency_process_grants_total,
        concurrency_process_grants_stale_total,
        concurrency_reconcile_total,
        concurrency_reconcile_duration,
        concurrency_pending_grants,
        concurrency_grant_next_hop_skips,
        concurrency_grant_vanished_requests,
        concurrency_request_floor_lag_ms,
        concurrency_request_noted_reads,
        concurrency_request_noted_keys,
        concurrency_request_noted_overflows,
        concurrency_request_floor_rebuild_rows,
        concurrency_request_writes_abandoned,
        floating_limit_refresh_resets,
        floating_waiter_probes,
        concurrency_requester_count_read_duration,
        concurrency_requester_count_served_from_memory,
        slatedb_durable_seq,
        slatedb_manifest_revisions,
        slatedb_manifest_last_l0_seq,
        slatedb_manifest_l0_count,
        slatedb_manifest_compacted_count,
        slatedb_manifest_checkpoints_count,
        slatedb,
        tokio_runtime,
        #[cfg(unix)]
        jemalloc,
    })
}

const BACKGROUND_ACTION_QUEUE_SIZE_METRIC: &str = "silo_background_actions_queue_size";
const BACKGROUND_ACTION_QUEUE_SIZE_HELP: &str =
    "Number of Silo background action jobs waiting or scheduled to run";
const BACKGROUND_ACTION_RUNNING_SIZE_METRIC: &str = "silo_background_actions_running_size";
const BACKGROUND_ACTION_RUNNING_SIZE_HELP: &str =
    "Number of Silo background action jobs currently running";

/// Most queues a tenant exports as their own series per shard, queue kind and
/// gauge. Its other queues are summed into one overflow series per task group.
pub const BACKGROUND_ACTION_QUEUE_SERIES_LIMIT: usize = 50;

/// `queue` label of an overflow series. The series also carries
/// `queue_overflow="true"`, which no per-queue series has, so it cannot be
/// mistaken for a queue that happens to share this name.
pub const BACKGROUND_ACTION_OVERFLOW_QUEUE: &str = "<other queues>";

/// Append the `silo_background_actions_queue_size` and
/// `silo_background_actions_running_size` gauge families to `out` in
/// Prometheus text format for the series `shards` export at `now_ms`.
///
/// For each shard, tenant, queue kind and gauge, the
/// [`BACKGROUND_ACTION_QUEUE_SERIES_LIMIT`] queues with the most jobs across
/// all task groups are exported, each with one series per task group it has
/// jobs in (ties go to the lexicographically smaller queue name). A queue's
/// concurrency limit spans task groups, so a queue is ranked by its total
/// rather than by its share in any one task group. The tenant's other queues
/// are summed into one [`BACKGROUND_ACTION_OVERFLOW_QUEUE`] series per task
/// group, so the series of each task group still add up to its total and the
/// output size depends on the number of tenants and task groups rather than
/// queues.
///
/// These families are written straight from each shard's in-memory counters
/// when `/metrics` is requested instead of living in the registry, so nothing
/// is recomputed between requests. Ranking holds one entry per queue of the
/// shard being written until that shard's series are written.
pub fn encode_background_action_metrics(
    shards: &[(String, Arc<JobStoreShard>)],
    now_ms: i64,
    out: &mut Vec<u8>,
) {
    let mut running = Vec::new();
    write_gauge_family_header(
        out,
        BACKGROUND_ACTION_QUEUE_SIZE_METRIC,
        BACKGROUND_ACTION_QUEUE_SIZE_HELP,
    );
    write_gauge_family_header(
        &mut running,
        BACKGROUND_ACTION_RUNNING_SIZE_METRIC,
        BACKGROUND_ACTION_RUNNING_SIZE_HELP,
    );
    for (shard_label, shard) in shards {
        let mut tenants: HashMap<String, TenantQueues> = HashMap::new();
        shard.for_each_background_action_queue_series(now_ms, |series| {
            if !tenants.contains_key(series.tenant) {
                tenants.insert(series.tenant.to_string(), TenantQueues::default());
            }
            if let Some(tenant) = tenants.get_mut(series.tenant) {
                tenant.add(&series);
            }
        });

        for (tenant_name, tenant) in &tenants {
            for (bucket, kind_groups) in BUCKETS.iter().zip(&tenant.groups) {
                let (buf, metric) = if *bucket == BACKGROUND_ACTION_RUNNING_SIZE_BUCKET {
                    (&mut running, BACKGROUND_ACTION_RUNNING_SIZE_METRIC)
                } else {
                    (&mut *out, BACKGROUND_ACTION_QUEUE_SIZE_METRIC)
                };
                for (queue_kind, group) in QUEUE_KINDS.iter().zip(kind_groups) {
                    let labels = GroupLabels {
                        shard: shard_label,
                        tenant: tenant_name,
                        queue_kind,
                        task_groups: &tenant.task_groups,
                    };
                    group.write(buf, metric, &labels);
                }
            }
        }
    }
    out.extend_from_slice(&running);
}

/// Status buckets in the order [`bucket_index`] numbers them.
const BUCKETS: [&str; 2] = [
    BACKGROUND_ACTION_QUEUE_SIZE_BUCKET,
    BACKGROUND_ACTION_RUNNING_SIZE_BUCKET,
];
/// Queue kinds in the order [`kind_index`] numbers them.
const QUEUE_KINDS: [&str; 2] = [
    BACKGROUND_ACTION_EXPLICIT_QUEUE_KIND,
    BACKGROUND_ACTION_IMPLICIT_QUEUE_KIND,
];

fn bucket_index(status_bucket: &str) -> usize {
    usize::from(status_bucket == BACKGROUND_ACTION_RUNNING_SIZE_BUCKET)
}

fn kind_index(queue_kind: &str) -> usize {
    usize::from(queue_kind == BACKGROUND_ACTION_IMPLICIT_QUEUE_KIND)
}

/// One tenant's background action series on one shard.
#[derive(Debug, Default)]
struct TenantQueues {
    /// The task groups the tenant's series use. Queues refer to them by index.
    task_groups: Vec<String>,
    /// Indexed by `[bucket_index][kind_index]`.
    groups: [[QueueGroup; 2]; 2],
}

impl TenantQueues {
    fn add(&mut self, series: &BackgroundActionQueueSeries<'_>) {
        let task_group = match self
            .task_groups
            .iter()
            .position(|task_group| task_group == series.task_group)
        {
            Some(index) => index,
            None => {
                self.task_groups.push(series.task_group.to_string());
                self.task_groups.len() - 1
            }
        };
        self.groups[bucket_index(series.status_bucket)][kind_index(series.queue_kind)].add(
            series.queue,
            task_group,
            series.value,
        );
    }
}

/// The queues of one tenant, status bucket and queue kind on one shard.
#[derive(Debug, Default)]
struct QueueGroup {
    /// Each queue's `(task group index, value)` pairs.
    queues: HashMap<String, Vec<(usize, u64)>>,
}

impl QueueGroup {
    fn add(&mut self, queue: &str, task_group: usize, value: u64) {
        if let Some(values) = self.queues.get_mut(queue) {
            values.push((task_group, value));
            return;
        }
        self.queues
            .insert(queue.to_string(), vec![(task_group, value)]);
    }

    /// The names of the queues exported as their own series: the
    /// [`BACKGROUND_ACTION_QUEUE_SERIES_LIMIT`] with the largest totals, ties
    /// going to the smaller name.
    fn kept_queues(&self) -> HashSet<&str> {
        // A min-heap on (total, reversed name): popping drops the lowest total,
        // and among equal totals the larger name.
        let mut top: BinaryHeap<Reverse<(u64, Reverse<&str>)>> =
            BinaryHeap::with_capacity(BACKGROUND_ACTION_QUEUE_SERIES_LIMIT + 1);
        for (queue, values) in &self.queues {
            let total = values
                .iter()
                .fold(0u64, |total, (_, value)| total.saturating_add(*value));
            top.push(Reverse((total, Reverse(queue.as_str()))));
            if top.len() > BACKGROUND_ACTION_QUEUE_SERIES_LIMIT {
                top.pop();
            }
        }
        top.into_iter()
            .map(|Reverse((_, Reverse(queue)))| queue)
            .collect()
    }

    fn write(&self, out: &mut Vec<u8>, metric: &str, labels: &GroupLabels<'_>) {
        let kept = self.kept_queues();
        // Per task group index: the summed value of the folded queues, if any.
        let mut overflow: Vec<Option<u64>> = vec![None; labels.task_groups.len()];
        for (queue, values) in &self.queues {
            let is_kept = kept.contains(queue.as_str());
            for (task_group, value) in values {
                if is_kept {
                    if let Some(task_group) = labels.task_groups.get(*task_group) {
                        write_background_action_series(
                            out,
                            metric,
                            &labels.series(task_group),
                            queue,
                            *value,
                            false,
                        );
                    }
                } else if let Some(slot) = overflow.get_mut(*task_group) {
                    *slot = Some(slot.unwrap_or(0).saturating_add(*value));
                }
            }
        }
        for (task_group, value) in labels.task_groups.iter().zip(overflow) {
            if let Some(value) = value {
                write_background_action_series(
                    out,
                    metric,
                    &labels.series(task_group),
                    BACKGROUND_ACTION_OVERFLOW_QUEUE,
                    value,
                    true,
                );
            }
        }
    }
}

/// Labels shared by one [`QueueGroup`]'s series.
struct GroupLabels<'a> {
    shard: &'a str,
    tenant: &'a str,
    queue_kind: &'a str,
    task_groups: &'a [String],
}

impl<'a> GroupLabels<'a> {
    fn series(&self, task_group: &'a str) -> SeriesLabels<'a> {
        SeriesLabels {
            shard: self.shard,
            tenant: self.tenant,
            task_group,
            queue_kind: self.queue_kind,
        }
    }
}

/// Labels of one series other than `queue`.
struct SeriesLabels<'a> {
    shard: &'a str,
    tenant: &'a str,
    task_group: &'a str,
    queue_kind: &'a str,
}

fn write_gauge_family_header(out: &mut Vec<u8>, metric: &str, help: &str) {
    for part in [
        "# HELP ",
        metric,
        " ",
        help,
        "\n# TYPE ",
        metric,
        " gauge\n",
    ] {
        out.extend_from_slice(part.as_bytes());
    }
}

fn write_background_action_series(
    out: &mut Vec<u8>,
    metric: &str,
    labels: &SeriesLabels<'_>,
    queue: &str,
    value: u64,
    overflow: bool,
) {
    out.extend_from_slice(metric.as_bytes());
    let pairs = [
        ("{shard=\"", labels.shard),
        ("\",tenant=\"", labels.tenant),
        ("\",task_group=\"", labels.task_group),
        ("\",queue=\"", queue),
        ("\",queue_kind=\"", labels.queue_kind),
    ];
    for (prefix, label_value) in pairs {
        out.extend_from_slice(prefix.as_bytes());
        escape_label_value(out, label_value);
    }
    if overflow {
        out.extend_from_slice(b"\",queue_overflow=\"true");
    }
    out.extend_from_slice(b"\"} ");
    out.extend_from_slice(value.to_string().as_bytes());
    out.push(b'\n');
}

/// Escape a label value for the Prometheus text format: backslash, double
/// quote and line feed are the only characters that need it.
fn escape_label_value(out: &mut Vec<u8>, value: &str) {
    for byte in value.bytes() {
        match byte {
            b'\\' => out.extend_from_slice(b"\\\\"),
            b'"' => out.extend_from_slice(b"\\\""),
            b'\n' => out.extend_from_slice(b"\\n"),
            other => out.push(other),
        }
    }
}

#[derive(Clone)]
struct MetricsEndpointState {
    registry: Arc<Registry>,
    /// Source of the background action gauge families; `None` for binaries
    /// that own no shards.
    factory: Option<Arc<ShardFactory>>,
}

fn encode_metrics_endpoint(state: &MetricsEndpointState) -> prometheus::Result<Vec<u8>> {
    let mut buffer = Vec::new();
    TextEncoder::new().encode(&state.registry.gather(), &mut buffer)?;
    if let Some(factory) = &state.factory {
        let shards: Vec<(String, Arc<JobStoreShard>)> = factory
            .instances()
            .into_iter()
            .map(|(shard_id, shard)| (shard_id.to_string(), shard))
            .collect();
        encode_background_action_metrics(&shards, now_epoch_ms(), &mut buffer);
    }
    Ok(buffer)
}

/// Axum handler that encodes the registry, and the background action gauge
/// families when the endpoint has a shard factory, in Prometheus text format.
async fn metrics_handler(State(state): State<MetricsEndpointState>) -> impl IntoResponse {
    // Encoding is CPU-bound and grows with the number of series, so it runs off
    // the async worker threads.
    let error = match tokio::task::spawn_blocking(move || encode_metrics_endpoint(&state)).await {
        Ok(Ok(buffer)) => {
            return (
                StatusCode::OK,
                [("content-type", "text/plain; version=0.0.4; charset=utf-8")],
                buffer,
            );
        }
        Ok(Err(e)) => e.to_string(),
        Err(e) => e.to_string(),
    };
    error!(error = %error, "failed to encode metrics");
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        [("content-type", "text/plain; charset=utf-8")],
        format!("Failed to encode metrics: {error}").into_bytes(),
    )
}

/// Router serving `/metrics` from `registry`, plus the background action gauge
/// families of `factory`'s shards when a factory is given. Responses are
/// gzip-compressed for clients that accept it.
pub fn metrics_router(registry: Arc<Registry>, factory: Option<Arc<ShardFactory>>) -> Router {
    Router::new()
        .route("/metrics", get(metrics_handler))
        .with_state(MetricsEndpointState { registry, factory })
        .layer(CompressionLayer::new().quality(CompressionLevel::Fastest))
}

async fn serve_metrics_router(
    addr: SocketAddr,
    app: Router,
    mut shutdown: broadcast::Receiver<()>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let listener = tokio::net::TcpListener::bind(addr).await?;
    debug!(addr = %addr, "metrics server started");

    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = shutdown.recv().await;
            debug!("metrics server shutting down");
        })
        .await?;

    Ok(())
}

/// Serve a Prometheus `/metrics` endpoint backed by `registry` alone.
///
/// Used by the silo-compactor binary, which owns no shards.
pub async fn serve_registry(
    addr: SocketAddr,
    registry: Arc<Registry>,
    shutdown: broadcast::Receiver<()>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    serve_metrics_router(addr, metrics_router(registry, None), shutdown).await
}

/// Run the Prometheus metrics HTTP server backed by silo's `Metrics` registry
/// and the background action counters of `factory`'s shards.
pub async fn run_metrics_server(
    addr: SocketAddr,
    metrics: Metrics,
    factory: Arc<ShardFactory>,
    shutdown: broadcast::Receiver<()>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    serve_metrics_router(
        addr,
        metrics_router(metrics.registry.clone(), Some(factory)),
        shutdown,
    )
    .await
}

/// Map a tonic status code to a short uppercase label matching the gRPC spec
/// (e.g. "OK", "NOT_FOUND", "INTERNAL").
fn grpc_code_label(code: tonic::Code) -> &'static str {
    match code {
        tonic::Code::Ok => "OK",
        tonic::Code::Cancelled => "CANCELLED",
        tonic::Code::Unknown => "UNKNOWN",
        tonic::Code::InvalidArgument => "INVALID_ARGUMENT",
        tonic::Code::DeadlineExceeded => "DEADLINE_EXCEEDED",
        tonic::Code::NotFound => "NOT_FOUND",
        tonic::Code::AlreadyExists => "ALREADY_EXISTS",
        tonic::Code::PermissionDenied => "PERMISSION_DENIED",
        tonic::Code::ResourceExhausted => "RESOURCE_EXHAUSTED",
        tonic::Code::FailedPrecondition => "FAILED_PRECONDITION",
        tonic::Code::Aborted => "ABORTED",
        tonic::Code::OutOfRange => "OUT_OF_RANGE",
        tonic::Code::Unimplemented => "UNIMPLEMENTED",
        tonic::Code::Internal => "INTERNAL",
        tonic::Code::Unavailable => "UNAVAILABLE",
        tonic::Code::DataLoss => "DATA_LOSS",
        tonic::Code::Unauthenticated => "UNAUTHENTICATED",
    }
}

/// RAII guard holding one call in `silo_grpc_requests_in_flight`. Created by
/// [`Metrics::grpc_in_flight`], which bumps the gauge; `Drop` takes it back
/// down. The decrement lives in `Drop` because a client that cancels a call
/// makes the server drop the handler future before it completes, so code
/// placed after the `.await` would never run and the gauge would leak upward.
#[must_use = "the call stops being counted as soon as the guard is dropped"]
pub struct GrpcInFlightGuard {
    gauge: Gauge,
}

impl Drop for GrpcInFlightGuard {
    fn drop(&mut self) {
        self.gauge.dec();
    }
}

/// Tower layer that records `silo_grpc_requests_total` and
/// `silo_grpc_request_duration_seconds` for every gRPC request that finishes,
/// and holds `silo_grpc_requests_in_flight` up while a request is being
/// handled.
///
/// When metrics are `None` the layer is a no-op passthrough.
#[derive(Clone)]
pub struct GrpcMetricsLayer {
    metrics: Option<Metrics>,
}

impl GrpcMetricsLayer {
    pub fn new(metrics: Option<Metrics>) -> Self {
        Self { metrics }
    }
}

impl<S> Layer<S> for GrpcMetricsLayer {
    type Service = GrpcMetricsService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        GrpcMetricsService {
            inner,
            metrics: self.metrics.clone(),
        }
    }
}

/// Tower service that wraps an inner service and records gRPC metrics.
#[derive(Clone)]
pub struct GrpcMetricsService<S> {
    inner: S,
    metrics: Option<Metrics>,
}

type HttpRequest<T> = tonic::codegen::http::Request<T>;
type HttpResponse<T> = tonic::codegen::http::Response<T>;

impl<S, ReqBody, ResBody> Service<HttpRequest<ReqBody>> for GrpcMetricsService<S>
where
    S: Service<HttpRequest<ReqBody>, Response = HttpResponse<ResBody>> + Clone + Send + 'static,
    <S as Service<HttpRequest<ReqBody>>>::Future: Send + 'static,
    <S as Service<HttpRequest<ReqBody>>>::Error: Send + 'static,
    ReqBody: Send + 'static,
    ResBody: Send + 'static,
{
    type Response = HttpResponse<ResBody>;
    type Error = <S as Service<HttpRequest<ReqBody>>>::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: HttpRequest<ReqBody>) -> Self::Future {
        let metrics = self.metrics.clone();
        // Extract method name before req is moved into the inner call.
        // The path string is borrowed from the request URI so we only allocate
        // when metrics are enabled.
        let method = if metrics.is_some() {
            let path = req.uri().path();
            Some(
                path.rsplit_once('/')
                    .map(|(_, m)| m.to_owned())
                    .unwrap_or_else(|| path.to_owned()),
            )
        } else {
            None
        };
        // Clone a fresh service for future poll_ready calls, then swap so we
        // use the already-ready instance for this call.
        let clone = self.inner.clone();
        let mut inner = std::mem::replace(&mut self.inner, clone);
        Box::pin(async move {
            let start = std::time::Instant::now();
            let method = method.as_deref().unwrap_or("unknown");
            // Held across the await: released when the call returns, and also
            // when the client cancels it and this future is dropped mid-flight.
            let _in_flight = metrics.as_ref().map(|m| m.grpc_in_flight(method));
            let result = inner.call(req).await;
            if let Some(ref m) = metrics {
                let duration = start.elapsed().as_secs_f64();
                let code = match &result {
                    Ok(resp) => tonic::Status::from_header_map(resp.headers())
                        .map_or(tonic::Code::Ok, |s| s.code()),
                    Err(_) => tonic::Code::Internal,
                };
                let status = grpc_code_label(code);
                m.record_grpc_request(method, status);
                m.record_grpc_duration(method, duration);
            }
            result
        })
    }
}
