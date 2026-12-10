use crate::compaction_schedule::{CompactionSchedule, CompactionScheduleError};
use serde::{Deserialize, Deserializer, Serialize};
use std::borrow::Cow;
use std::fs;
use std::path::Path;
use std::time::Duration;

/// Custom deserializer for slatedb::config::Settings that merges user-provided
/// values with defaults. This is necessary because slatedb's Settings struct
/// doesn't use #[serde(default)] on its fields, so serde requires all non-Option
/// fields to be present when any field is specified.
///
/// Silo's default diverges from slatedb's in one place: the embedded compactor
/// is off unless the user explicitly configures it. If the user's TOML has no
/// `compactor_options` key, we strip it from the default base so the merged
/// result has `compactor_options: None` → no in-process compactor. If the user
/// does provide `compactor_options`, we seed the base with
/// `Some(CompactorOptions::default())` so their partial overrides merge onto a
/// complete set of fields (CompactorOptions lacks per-field serde defaults).
fn deserialize_slatedb_settings<'de, D>(
    deserializer: D,
) -> Result<Option<slatedb::config::Settings>, D::Error>
where
    D: Deserializer<'de>,
{
    // Deserialize as an optional TOML table
    let user_config: Option<toml::Table> = Option::deserialize(deserializer)?;

    match user_config {
        None => Ok(None),
        Some(user_table) => {
            // Silo default: embedded compactor off unless the user asks for it.
            let user_has_compactor_options = user_table.contains_key("compactor_options");
            let defaults = slatedb::config::Settings {
                compactor_options: if user_has_compactor_options {
                    Some(slatedb::config::CompactorOptions::default())
                } else {
                    None
                },
                ..slatedb::config::Settings::default()
            };
            let default_str = toml::to_string(&defaults).map_err(serde::de::Error::custom)?;
            let mut merged: toml::Table =
                toml::from_str(&default_str).map_err(serde::de::Error::custom)?;

            // Deep merge user config into defaults
            deep_merge_toml(&mut merged, user_table);

            // Deserialize merged config back to Settings
            let settings: slatedb::config::Settings =
                merged.try_into().map_err(serde::de::Error::custom)?;

            Ok(Some(settings))
        }
    }
}

/// Recursively merge overlay table into base table. Values in overlay take precedence.
fn deep_merge_toml(base: &mut toml::Table, overlay: toml::Table) {
    for (key, value) in overlay {
        match (base.get_mut(&key), value) {
            // Both are tables: recursively merge
            (Some(toml::Value::Table(base_table)), toml::Value::Table(overlay_table)) => {
                deep_merge_toml(base_table, overlay_table);
            }
            // Otherwise: overlay value replaces base
            (_, value) => {
                base.insert(key, value);
            }
        }
    }
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct AppConfig {
    #[serde(default)]
    pub server: ServerConfig,
    #[serde(default)]
    pub coordination: CoordinationConfig,
    #[serde(default)]
    pub tenancy: TenancyConfig,
    #[serde(default)]
    pub gubernator: GubernatorSettings,
    #[serde(default)]
    pub webui: WebUiConfig,
    #[serde(default)]
    pub logging: LoggingConfig,
    #[serde(default)]
    pub metrics: MetricsConfig,
    pub database: DatabaseTemplate,
}

/// Logging configuration
#[derive(Debug, Deserialize, Serialize, Clone, Default)]
pub struct LoggingConfig {
    /// Log output format: "text" (default) or "json"
    #[serde(default)]
    pub format: LogFormat,
}

/// Log output format
#[derive(Debug, Deserialize, Serialize, Clone, Copy, Default, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum LogFormat {
    /// Human-readable text format (default)
    #[default]
    Text,
    /// Structured JSON format
    Json,
}

/// Prometheus metrics configuration
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct MetricsConfig {
    /// Enable Prometheus metrics endpoint
    #[serde(default = "default_metrics_enabled")]
    pub enabled: bool,
    /// Metrics listen address (e.g., "127.0.0.1:9090")
    #[serde(default = "default_metrics_addr")]
    pub addr: String,
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            enabled: default_metrics_enabled(),
            addr: default_metrics_addr(),
        }
    }
}

fn default_metrics_enabled() -> bool {
    true
}

fn default_metrics_addr() -> String {
    "127.0.0.1:9090".to_string()
}

/// Settings for Gubernator rate limiting service
#[derive(Debug, Deserialize, Serialize, Clone, Default)]
pub struct GubernatorSettings {
    /// Gubernator server address (e.g., "http://localhost:1051")
    /// If not set, rate limiting will be disabled and rate limit tasks will fail.
    pub address: Option<String>,
    /// Maximum time to wait for coalescing before sending a batch (default: 5ms)
    #[serde(default = "default_coalesce_interval_ms")]
    pub coalesce_interval_ms: u64,
    /// Maximum number of requests to batch together (default: 100)
    #[serde(default = "default_max_batch_size")]
    pub max_batch_size: usize,
    /// Connection timeout in milliseconds (default: 5000ms)
    #[serde(default = "default_connect_timeout_ms")]
    pub connect_timeout_ms: u64,
    /// Request timeout in milliseconds (default: 10000ms)
    #[serde(default = "default_request_timeout_ms")]
    pub request_timeout_ms: u64,
}

fn default_coalesce_interval_ms() -> u64 {
    5
}

fn default_max_batch_size() -> usize {
    100
}

fn default_connect_timeout_ms() -> u64 {
    5000
}

fn default_request_timeout_ms() -> u64 {
    10000
}

fn default_apply_wal_on_close() -> bool {
    true
}

pub const DEFAULT_CONCURRENCY_RECONCILE_INTERVAL_MS: u64 = 5000;

fn default_concurrency_reconcile_interval_ms() -> u64 {
    DEFAULT_CONCURRENCY_RECONCILE_INTERVAL_MS
}

fn default_hydrate_all_at_startup() -> bool {
    false
}

/// Default for `grant_scanner_batch_size`: max grants the scanner materializes,
/// status-gets, and commits in a single `process_grants` pass.
pub const DEFAULT_GRANT_SCANNER_BATCH_SIZE: usize = 256;

fn default_grant_scanner_batch_size() -> usize {
    DEFAULT_GRANT_SCANNER_BATCH_SIZE
}

/// Default for `grant_scanner_buffer_size`: max in-flight status lookups the
/// scanner buffers concurrently within a single `process_grants` pass.
pub const DEFAULT_GRANT_SCANNER_BUFFER_SIZE: usize = 64;

fn default_grant_scanner_buffer_size() -> usize {
    DEFAULT_GRANT_SCANNER_BUFFER_SIZE
}

/// Default for `grant_scanner_concurrency`: max per-queue `process_grants`
/// passes the scanner runs concurrently when draining pending grants.
pub const DEFAULT_GRANT_SCANNER_CONCURRENCY: usize = 8;

fn default_grant_scanner_concurrency() -> usize {
    DEFAULT_GRANT_SCANNER_CONCURRENCY
}

/// Default for `grant_scanner_cold_batch_size`: max reconciler-sourced
/// (cold-lane) queue entries merged into one drain iteration alongside all
/// event-driven (hot-lane) entries.
pub const DEFAULT_GRANT_SCANNER_COLD_BATCH_SIZE: usize = 64;

fn default_grant_scanner_cold_batch_size() -> usize {
    DEFAULT_GRANT_SCANNER_COLD_BATCH_SIZE
}

/// Default for `concurrency_reconcile_scan_slice`: max requester-counter keys
/// the periodic reconcile sweep walks per tick before saving a cursor and
/// yielding.
pub const DEFAULT_CONCURRENCY_RECONCILE_SCAN_SLICE: usize = 20_000;

fn default_concurrency_reconcile_scan_slice() -> usize {
    DEFAULT_CONCURRENCY_RECONCILE_SCAN_SLICE
}

/// Default for `holder_drift_scan_slice`: max hydrated queues the periodic
/// holder-drift report scans per tick before yielding; a full pass over all
/// hydrated queues spans multiple ticks on queue-heavy shards.
pub const DEFAULT_HOLDER_DRIFT_SCAN_SLICE: usize = 5_000;

fn default_holder_drift_scan_slice() -> usize {
    DEFAULT_HOLDER_DRIFT_SCAN_SLICE
}

/// Default for `orphan_holder_sweep_slice`: max durable holder rows the
/// periodic orphan holder sweep walks per tick before saving a cursor and
/// yielding.
pub const DEFAULT_ORPHAN_HOLDER_SWEEP_SLICE: usize = DEFAULT_HOLDER_DRIFT_SCAN_SLICE;

fn default_orphan_holder_sweep_slice() -> usize {
    DEFAULT_ORPHAN_HOLDER_SWEEP_SLICE
}

/// Default for `orphan_holder_grace_ms`: age a holder must reach before the
/// orphan sweep classifies it. Well beyond the lease TTL and the
/// grant-to-lease window, so an in-flight grant is never inspected.
pub const DEFAULT_ORPHAN_HOLDER_GRACE_MS: u64 = 60_000;

fn default_orphan_holder_grace_ms() -> u64 {
    DEFAULT_ORPHAN_HOLDER_GRACE_MS
}

/// Default for `orphan_holder_stale_ms`: age past which a holder with no
/// unexpired lease is purged regardless of its owner's status (24 hours).
pub const DEFAULT_ORPHAN_HOLDER_STALE_MS: u64 = 86_400_000;

fn default_orphan_holder_stale_ms() -> u64 {
    DEFAULT_ORPHAN_HOLDER_STALE_MS
}

/// Default for `grant_scanner_next_hop_skip_min_backlog`: minimum requester
/// backlog on a candidate's next concurrency hop before the scanner defers
/// granting the candidate while that hop is saturated. 0 disables the skip.
pub const DEFAULT_GRANT_SCANNER_NEXT_HOP_SKIP_MIN_BACKLOG: u64 = 1024;

fn default_grant_scanner_next_hop_skip_min_backlog() -> u64 {
    DEFAULT_GRANT_SCANNER_NEXT_HOP_SKIP_MIN_BACKLOG
}

/// Default for `grant_scanner_live_headroom_fraction`: fraction of each
/// queue's capacity the grant scanner leaves unfilled for immediate (live)
/// grants. 0.0 means the scanner may fill every slot.
pub const DEFAULT_GRANT_SCANNER_LIVE_HEADROOM_FRACTION: f64 = 0.0;

fn default_grant_scanner_live_headroom_fraction() -> f64 {
    DEFAULT_GRANT_SCANNER_LIVE_HEADROOM_FRACTION
}

/// Default for `floating_refresh_stale_ms`: how long a floating limit's
/// outstanding-refresh flag is trusted before silo treats the refresh as
/// lost and allows a replacement to be scheduled. A refresh whose lease is
/// heartbeated past this, or that waited this long to be leased, gets a
/// surplus replacement; both are leased and reported through the same
/// path and the last outcome wins.
pub const DEFAULT_FLOATING_REFRESH_STALE_MS: u64 = 60_000;

fn default_floating_refresh_stale_ms() -> u64 {
    DEFAULT_FLOATING_REFRESH_STALE_MS
}

/// Default for `floating_refresh_stale_max_ms`: the widest the stale window
/// grows. Each consecutive stale reset of one queue's flag doubles the
/// window from `floating_refresh_stale_ms`, so a refresh that is scheduled
/// but never leased costs a bounded number of resets per hour instead of
/// one per base window.
pub const DEFAULT_FLOATING_REFRESH_STALE_MAX_MS: u64 = 3_600_000;

fn default_floating_refresh_stale_max_ms() -> u64 {
    DEFAULT_FLOATING_REFRESH_STALE_MAX_MS
}

/// Default for `broker_tombstone_revive_after_generations`: how many scan
/// generations an ack tombstone may keep suppressing a re-observed task key
/// before the broker point-reads the row and, if it is still durable,
/// buffers it again. The same order as tombstone retention.
pub const DEFAULT_BROKER_TOMBSTONE_REVIVE_AFTER_GENERATIONS: u64 = 64;

fn default_broker_tombstone_revive_after_generations() -> u64 {
    DEFAULT_BROKER_TOMBSTONE_REVIVE_AFTER_GENERATIONS
}

/// Default for `broker_full_rescan_interval_ms`: how often a broker scan
/// ignores its scan floor and reads the whole task group range. Every writer
/// of a task row tells the broker the row's key; the full rescan bounds how
/// long a row a writer failed to note can go unnoticed.
pub const DEFAULT_BROKER_FULL_RESCAN_INTERVAL_MS: u64 = 60_000;

fn default_broker_full_rescan_interval_ms() -> u64 {
    DEFAULT_BROKER_FULL_RESCAN_INTERVAL_MS
}

/// Default for `broker_keyed_read_min_lag_ms`: how far behind the current
/// time a task row's start time has to be for the broker to read the row by
/// its key instead of lowering its scan floor to it. A scan steps over every
/// row and tombstone between its floor and the current time, so lowering the
/// floor to an old row costs one scan that whole span; a point read costs the
/// same whatever the row's age. Rows newer than this lower the floor, because
/// one short range scan serves a burst of recent writes more cheaply than a
/// point read per row. One second covers the writes that land while a scan
/// is running without letting the floor follow a backlog.
pub const DEFAULT_BROKER_KEYED_READ_MIN_LAG_MS: u64 = 1_000;

fn default_broker_keyed_read_min_lag_ms() -> u64 {
    DEFAULT_BROKER_KEYED_READ_MIN_LAG_MS
}

/// Default for `broker_keyed_read_max_keys`: how many task keys a broker
/// holds for reading by key before a further old row lowers the scan floor
/// instead. The same size as the broker's buffer, which is the most rows a
/// broker can take in before it stops reading.
pub const DEFAULT_BROKER_KEYED_READ_MAX_KEYS: u64 = 8_192;

fn default_broker_keyed_read_max_keys() -> u64 {
    DEFAULT_BROKER_KEYED_READ_MAX_KEYS
}

/// Default for `lease_reaper_full_scan_interval_ms`: how often the lease
/// reaper scans a shard's whole lease range instead of reading only the
/// leases its in-memory index reports due. Every writer of a lease row adds
/// it to the index; the full scan bounds how long a lease a writer failed to
/// add can stay expired without being reaped. Each shard takes its scans at
/// its own offset within the interval, so the shards a node opens together
/// do not all scan on the same reaper tick.
pub const DEFAULT_LEASE_REAPER_FULL_SCAN_INTERVAL_MS: u64 = 60_000;

fn default_lease_reaper_full_scan_interval_ms() -> u64 {
    DEFAULT_LEASE_REAPER_FULL_SCAN_INTERVAL_MS
}

/// Default for `grant_scanner_request_floor`: whether a grant scanner pass
/// starts reading a queue's request rows at the queue's request floor, the
/// key below which earlier passes proved every row granted or deleted.
pub const DEFAULT_GRANT_SCANNER_REQUEST_FLOOR: bool = true;

fn default_grant_scanner_request_floor() -> bool {
    DEFAULT_GRANT_SCANNER_REQUEST_FLOOR
}

/// Default for `grant_scanner_request_floor_min_lag_ms`: a request row
/// written at most this much start time below its queue's floor lowers the
/// floor to its key, and one written further below is read by key instead.
pub const DEFAULT_GRANT_SCANNER_REQUEST_FLOOR_MIN_LAG_MS: u64 = 1_000;

fn default_grant_scanner_request_floor_min_lag_ms() -> u64 {
    DEFAULT_GRANT_SCANNER_REQUEST_FLOOR_MIN_LAG_MS
}

/// Default for `grant_scanner_request_noted_max_keys`: most request keys a
/// queue keeps noted below its floor, each read by key on every pass until
/// its row is granted or deleted.
pub const DEFAULT_GRANT_SCANNER_REQUEST_NOTED_MAX_KEYS: usize = 4096;

fn default_grant_scanner_request_noted_max_keys() -> usize {
    DEFAULT_GRANT_SCANNER_REQUEST_NOTED_MAX_KEYS
}

/// Default for `grant_scanner_request_floor_rebuild_interval_ms`: how long a
/// queue's request floor is used before a pass drops it and reads the
/// queue's request rows from the start. Every writer of a request row tells
/// the floor; the rebuild bounds how long a row the floor does not know of
/// can wait below it.
pub const DEFAULT_GRANT_SCANNER_REQUEST_FLOOR_REBUILD_INTERVAL_MS: u64 = 60_000;

fn default_grant_scanner_request_floor_rebuild_interval_ms() -> u64 {
    DEFAULT_GRANT_SCANNER_REQUEST_FLOOR_REBUILD_INTERVAL_MS
}

/// Default for `grant_scanner_commit_chunk_size`: max grants a
/// `process_grants` pass accumulates before committing their edits durably
/// and waking the granted task groups' brokers. Smaller chunks stream grants
/// out of a long read-bound pass earlier (lower leasable latency); larger
/// chunks amortize commit overhead.
pub const DEFAULT_GRANT_SCANNER_COMMIT_CHUNK_SIZE: usize = 16;

fn default_grant_scanner_commit_chunk_size() -> usize {
    DEFAULT_GRANT_SCANNER_COMMIT_CHUNK_SIZE
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct DatabaseTemplate {
    pub backend: Backend,
    /// May contain "%shard%" placeholder that will be replaced with the shard number
    pub path: String,
    /// Optional separate WAL storage configuration.
    /// If not set, WAL uses the same backend/path as the main store.
    #[serde(default)]
    pub wal: Option<WalConfig>,
    /// Whether to flush WAL data to object storage (SSTs) before closing shards.
    /// When true and a separate local WAL is configured, closing a shard will:
    /// 1. Flush all memtable data to SSTs in object storage
    /// 2. Close the database
    /// 3. Delete the local WAL directory
    ///
    /// This ensures durability and allows shards to be reopened elsewhere.
    /// Defaults to true.
    #[serde(default = "default_apply_wal_on_close")]
    pub apply_wal_on_close: bool,
    /// Interval in milliseconds for periodic concurrency request reconciliation.
    /// This background task scans pending requests and re-triggers grant processing
    /// to self-heal from missed in-memory notifications.
    #[serde(default = "default_concurrency_reconcile_interval_ms")]
    pub concurrency_reconcile_interval_ms: u64,
    /// Interval in seconds for the periodic counter reconciliation background
    /// task that re-derives counter truth from JOB_INFO/JOB_STATUS to correct
    /// drift caused by the standalone compactor dropping terminal job rows,
    /// and recounts every per-queue concurrency requester counter from its
    /// live request rows. `None` (the default) disables the task entirely.
    /// `Some(n)` runs it every `n` seconds. Other counter writes (in
    /// transactions, in `reconcile_pending_requests`, etc.) are unaffected.
    #[serde(default)]
    pub counter_reconciliation_seconds: Option<u64>,
    /// When true, scan every concurrency holder into the in-memory cache before
    /// the shard accepts traffic, and treat later `ensure_hydrated` misses as
    /// empty queues. When false, no startup scan runs and the singleflighted
    /// per-queue `ensure_hydrated` path hydrates each queue lazily on first
    /// access. Defaults to false.
    #[serde(default = "default_hydrate_all_at_startup")]
    pub hydrate_all_at_startup: bool,
    /// Max grants the background grant scanner materializes, status-checks, and
    /// commits in a single `process_grants` pass. A single accumulated grant
    /// request can be arbitrarily large; this caps peak per-pass memory, and the
    /// scanner iterates as many passes as needed to drain the backlog. Defaults
    /// to 256. Values below 1 are treated as 1.
    #[serde(default = "default_grant_scanner_batch_size")]
    pub grant_scanner_batch_size: usize,
    /// Max in-flight job-status lookups the grant scanner buffers concurrently
    /// within a single `process_grants` pass. Caps slatedb-side block-fetch
    /// fan-out while the scanner validates a large pending backlog. Defaults to
    /// 64. Values below 1 are treated as 1.
    #[serde(default = "default_grant_scanner_buffer_size")]
    pub grant_scanner_buffer_size: usize,
    /// Max per-queue `process_grants` passes the grant scanner runs concurrently
    /// when draining pending grants. Each pending entry is a unique
    /// (tenant, queue), so passes never share a gating queue; this bounds the
    /// fan-out so peak memory stays proportional to this value. Defaults to 8.
    /// Values below 1 are treated as 1.
    #[serde(default = "default_grant_scanner_concurrency")]
    pub grant_scanner_concurrency: usize,
    /// Max reconciler-sourced (cold-lane) queue entries the grant scanner
    /// merges into a single drain iteration alongside all event-driven
    /// (hot-lane) entries. Bounds how long a reconcile-sweep backlog can delay
    /// servicing a release-driven nudge. Defaults to 64. Values below 1 are
    /// treated as 1.
    #[serde(default = "default_grant_scanner_cold_batch_size")]
    pub grant_scanner_cold_batch_size: usize,
    /// Max requester-counter keys the periodic concurrency reconcile sweep
    /// walks per tick. The sweep resumes from a cursor on the next tick, so
    /// full keyspace coverage spans multiple ticks on queue-heavy shards
    /// instead of re-scanning everything every tick. Defaults to 20000.
    /// Values below 1 are treated as 1.
    #[serde(default = "default_concurrency_reconcile_scan_slice")]
    pub concurrency_reconcile_scan_slice: usize,
    /// Max hydrated queues the periodic holder-drift report scans per tick.
    /// A full drift pass over all hydrated queues spans multiple ticks; the
    /// drift gauge updates at full-pass boundaries. Defaults to 5000. Values
    /// below 1 are treated as 1.
    #[serde(default = "default_holder_drift_scan_slice")]
    pub holder_drift_scan_slice: usize,
    /// Max durable concurrency holder rows the periodic orphan holder sweep
    /// walks per reconcile tick. The sweep resumes from a cursor on the next
    /// tick, so a full pass over the shard's holders spans multiple ticks; a
    /// holder is purged only after it is classified orphan on two consecutive
    /// full passes. Defaults to 5000. Values below 1 are treated as 1.
    #[serde(default = "default_orphan_holder_sweep_slice")]
    pub orphan_holder_sweep_slice: usize,
    /// Age in milliseconds a concurrency holder must reach before the orphan
    /// sweep classifies it, so a freshly granted holder whose lease or task
    /// write is still landing is never inspected. Defaults to 60000.
    #[serde(default = "default_orphan_holder_grace_ms")]
    pub orphan_holder_grace_ms: u64,
    /// Age in milliseconds past which a concurrency holder with no unexpired
    /// lease is purged regardless of its owner's status. This recovers
    /// holders whose record carries no owner and chains parked for longer
    /// than any legitimate wait, at the cost of a single over-admit on that
    /// queue. Zero disables this age-only rule. Defaults to 86400000 (24
    /// hours).
    #[serde(default = "default_orphan_holder_stale_ms")]
    pub orphan_holder_stale_ms: u64,
    /// Minimum requester backlog on a candidate's next concurrency hop before
    /// the grant scanner defers granting the candidate while that hop is
    /// saturated (avoids parking holders behind a deeply backlogged
    /// downstream queue). 0 disables the skip. Defaults to 1024.
    #[serde(default = "default_grant_scanner_next_hop_skip_min_backlog")]
    pub grant_scanner_next_hop_skip_min_backlog: u64,
    /// When true, a job that starts waiting on a full concurrency queue is
    /// written priority-ordered: the grant scanner serves a queue's waiters
    /// by priority, then start time. When false it is written
    /// start-time-ordered, and priority only orders waiters that share a
    /// start millisecond. Waiters of both orders are read and granted either
    /// way, start-time-ordered ones first. Defaults to false. A binary that
    /// only knows start-time-ordered waiters misreads priority-ordered ones,
    /// so every binary that can own a shard must read both before this is
    /// turned on.
    #[serde(default)]
    pub concurrency_request_priority_order: bool,
    /// Fraction of each queue's capacity the grant scanner leaves unfilled
    /// for immediate (live) grants, so fresh enqueues keep instant admission
    /// while the scanner digs out a deferred backlog. Clamped to [0.0, 0.9].
    /// Defaults to 0.0 (scanner may fill every slot).
    #[serde(default = "default_grant_scanner_live_headroom_fraction")]
    pub grant_scanner_live_headroom_fraction: f64,
    /// Max grants a `process_grants` pass accumulates before committing their
    /// edits durably and waking the granted task groups' brokers. Values
    /// below 1 are treated as 1. Defaults to 16.
    #[serde(default = "default_grant_scanner_commit_chunk_size")]
    pub grant_scanner_commit_chunk_size: usize,
    /// Whether a grant scanner pass starts reading a queue's request rows at
    /// the queue's request floor: the key below which earlier passes proved
    /// every row granted or deleted, so the pass does not step over their
    /// SlateDB tombstones. When false every pass reads from the start of the
    /// queue's request rows. Defaults to true.
    #[serde(default = "default_grant_scanner_request_floor")]
    pub grant_scanner_request_floor: bool,
    /// A request row written below its queue's request floor, in the floor's
    /// band and at most this much start time (ms) under it, lowers the floor
    /// to its key, and the next pass scans from there. A row written further
    /// below, or in another band, leaves the floor in place and is read by
    /// key. `72057594037927936` (2^56, more than two start times can differ
    /// by) or above lowers the floor for every write below it, so no row is
    /// read by key. Defaults to 1000.
    #[serde(default = "default_grant_scanner_request_floor_min_lag_ms")]
    pub grant_scanner_request_floor_min_lag_ms: u64,
    /// Most request keys a queue keeps noted below its request floor. Each
    /// is read by key on every pass until its row is granted or deleted. A
    /// write that would exceed the limit lowers the floor to its key
    /// instead. Defaults to 4096.
    #[serde(default = "default_grant_scanner_request_noted_max_keys")]
    pub grant_scanner_request_noted_max_keys: usize,
    /// How long (ms) a queue's request floor is used before a pass drops it
    /// and reads the queue's request rows from the start. Bounds how long a
    /// request row the floor does not know of can wait below it: one
    /// written without telling the floor, or one whose write committed more
    /// than 10 seconds after its writer stopped waiting for it. Nothing
    /// else finds such a row, so an interval too long to elapse leaves it
    /// unread. Zero drops the floor on every pass. Defaults to 60000.
    #[serde(default = "default_grant_scanner_request_floor_rebuild_interval_ms")]
    pub grant_scanner_request_floor_rebuild_interval_ms: u64,
    /// How long (ms) a floating limit's outstanding-refresh flag is trusted
    /// before the refresh is treated as lost and a replacement may be
    /// scheduled. Rows carrying no scheduled-at stamp are treated as stale
    /// immediately. Defaults to 60000.
    #[serde(default = "default_floating_refresh_stale_ms")]
    pub floating_refresh_stale_ms: u64,
    /// Cap (ms) on the stale window after consecutive stale resets of one
    /// queue's flag: the window is `floating_refresh_stale_ms` doubled per
    /// consecutive reset, up to this value. Any refresh outcome resets the
    /// count. A cap below the base window is treated as the base. Defaults
    /// to 3600000.
    #[serde(default = "default_floating_refresh_stale_max_ms")]
    pub floating_refresh_stale_max_ms: u64,
    /// Scan generations an ack tombstone may keep suppressing a task key the
    /// scanner keeps re-observing before the broker point-reads the row and
    /// revives it if it is still durable. Defaults to 64.
    #[serde(default = "default_broker_tombstone_revive_after_generations")]
    pub broker_tombstone_revive_after_generations: u64,
    /// How often (ms) a broker scan reads its whole task group range instead
    /// of starting at the scan floor, the start time below which every task
    /// row has already been dealt with. Bounds how long a task row written
    /// without telling the broker can wait. Defaults to 60000.
    #[serde(default = "default_broker_full_rescan_interval_ms")]
    pub broker_full_rescan_interval_ms: u64,
    /// How far (ms) behind the current time a task row's start time has to
    /// be for the broker to read the row by its key instead of lowering its
    /// scan floor to the row. A job granted a concurrency slot after waiting
    /// keeps its original start time, so its task row can be hours old when
    /// it is written; reading it by key keeps the scan's range, and so its
    /// cost, to recent writes. `9223372036854775807`, the largest integer
    /// a TOML file can hold, makes every row lower the floor. Defaults to
    /// 1000.
    #[serde(default = "default_broker_keyed_read_min_lag_ms")]
    pub broker_keyed_read_min_lag_ms: u64,
    /// How many task keys a broker holds for reading by key. When that many
    /// are waiting, a further old row lowers the scan floor instead, which
    /// `silo_broker_keyed_read_overflows_total` counts. Defaults to 8192.
    #[serde(default = "default_broker_keyed_read_max_keys")]
    pub broker_keyed_read_max_keys: u64,
    /// How often (ms) the lease reaper scans the shard's whole lease range.
    /// Between those scans it reads only the leases its in-memory index
    /// reports due, so the scan bounds how long an expired lease missing from
    /// the index can wait. A shard scans on its first pass after opening,
    /// again after an offset derived from its name that is at most one
    /// interval, and once per interval from there, so the shards on a node
    /// spread their scans across the interval. Zero scans on every pass.
    /// Defaults to 60000.
    #[serde(default = "default_lease_reaper_full_scan_interval_ms")]
    pub lease_reaper_full_scan_interval_ms: u64,
    /// When set, jobs that finished successfully (Succeeded) have all of their
    /// associated KV records re-put with a SlateDB row TTL expiring this many
    /// seconds in the future. `None` (the default) disables the behaviour for
    /// successful jobs. A typical value is 604800 (7 days).
    ///
    /// Adds work to the job-termination hot path.
    ///
    /// **Counter consistency:** when this is enabled, compaction will silently
    /// drop terminal `JOB_INFO`/`JOB_STATUS` rows, which the `COUNTER_*` rows
    /// do not see — counters can drift high over time. Pair with
    /// `counter_reconciliation_seconds = <interval>` to periodically rederive
    /// counter values from the surviving job rows.
    #[serde(default)]
    pub completed_job_expire_s: Option<u64>,
    /// When set, jobs that reach any non-success terminal status (Failed,
    /// Cancelled, etc.) have all of their associated KV records re-put with a
    /// SlateDB row TTL expiring this many seconds in the future. `None` (the
    /// default) disables the behaviour for failed/cancelled jobs. A typical
    /// value is 604800 (7 days).
    ///
    /// Adds work to the job-termination hot path.
    ///
    /// **Counter consistency:** when this is enabled, compaction will silently
    /// drop terminal `JOB_INFO`/`JOB_STATUS` rows, which the `COUNTER_*` rows
    /// do not see — counters can drift high over time. Pair with
    /// `counter_reconciliation_seconds = <interval>` to periodically rederive
    /// counter values from the surviving job rows.
    #[serde(default)]
    pub terminal_job_expire_s: Option<u64>,
    /// When set, every shard gets a full-compaction spec submitted once every
    /// this-many seconds. The period is divided into
    /// `periodic_full_compaction_slot_s` slots and each shard is pinned to one
    /// slot by a hash of its id, so a node's shards go cold one slot at a time
    /// and the cluster's submissions are spread across the period. `None` (the
    /// default) disables periodic compaction entirely (no ticker is spawned).
    /// The spec is consumed and executed by the standalone silo-compactor
    /// deployment, not by the silo pod itself.
    #[serde(default)]
    pub periodic_full_compaction_s: Option<u64>,
    /// Length in seconds of one slot of the periodic full-compaction schedule.
    /// Defaults to 60. A slot length that does not divide the period leaves a
    /// quiet tail at the end of each period; a slot longer than the period is
    /// shortened to the period, so every shard is submitted once per period in
    /// a single slot.
    #[serde(default = "default_periodic_full_compaction_slot_s")]
    pub periodic_full_compaction_slot_s: u64,
    /// When true, unfiltered per-tenant `SELECT COUNT(*)` statements are answered
    /// from per-status counters instead of a full status-index scan. See
    /// `DatabaseConfig::count_from_status_counters`. Defaults to true.
    #[serde(default = "default_count_from_status_counters")]
    pub count_from_status_counters: bool,
    /// One-shot backfill of the enqueue-time index for pre-existing jobs.
    /// See `EnqueueTimeIndexBackfillConfig`; disabled by default.
    #[serde(default)]
    pub enqueue_time_index_backfill: EnqueueTimeIndexBackfillConfig,
    /// Drain rows: enqueue-ordered copies of each non-terminal job's status
    /// and info rows. See `DrainRowsConfig`; off by default.
    #[serde(default)]
    pub drain_rows: DrainRowsConfig,
    /// Optional SlateDB-specific settings for tuning database performance.
    /// If not specified, SlateDB defaults are used. When partially specified,
    /// unspecified fields use SlateDB defaults.
    /// See <https://docs.rs/slatedb/latest/slatedb/config/struct.Settings.html> for all options.
    #[serde(default, deserialize_with = "deserialize_slatedb_settings")]
    pub slatedb: Option<slatedb::config::Settings>,
    /// Optional in-memory cache size configuration for SlateDB.
    /// Controls the sizes of the block cache (data blocks) and meta cache
    /// (SST indexes and bloom filters). If not specified, SlateDB defaults are used
    /// (512 MB for block cache, 128 MB for meta cache).
    #[serde(default)]
    pub memory_cache: Option<MemoryCacheConfig>,
}

impl DatabaseTemplate {
    /// The staggered full-compaction schedule these settings describe, or
    /// `None` when `periodic_full_compaction_s` is unset.
    pub fn compaction_schedule(
        &self,
    ) -> Result<Option<CompactionSchedule>, CompactionScheduleError> {
        self.periodic_full_compaction_s
            .map(|period_s| CompactionSchedule::new(period_s, self.periodic_full_compaction_slot_s))
            .transpose()
    }
}

impl Default for DatabaseTemplate {
    fn default() -> Self {
        Self {
            backend: Backend::default(),
            path: "/tmp/silo-%shard%".to_string(),
            wal: None,
            apply_wal_on_close: default_apply_wal_on_close(),
            concurrency_reconcile_interval_ms: default_concurrency_reconcile_interval_ms(),
            counter_reconciliation_seconds: None,
            hydrate_all_at_startup: default_hydrate_all_at_startup(),
            grant_scanner_batch_size: default_grant_scanner_batch_size(),
            grant_scanner_buffer_size: default_grant_scanner_buffer_size(),
            grant_scanner_concurrency: default_grant_scanner_concurrency(),
            grant_scanner_cold_batch_size: default_grant_scanner_cold_batch_size(),
            concurrency_reconcile_scan_slice: default_concurrency_reconcile_scan_slice(),
            holder_drift_scan_slice: default_holder_drift_scan_slice(),
            orphan_holder_sweep_slice: default_orphan_holder_sweep_slice(),
            orphan_holder_grace_ms: default_orphan_holder_grace_ms(),
            orphan_holder_stale_ms: default_orphan_holder_stale_ms(),
            grant_scanner_next_hop_skip_min_backlog:
                default_grant_scanner_next_hop_skip_min_backlog(),
            concurrency_request_priority_order: false,
            grant_scanner_live_headroom_fraction: default_grant_scanner_live_headroom_fraction(),
            grant_scanner_commit_chunk_size: default_grant_scanner_commit_chunk_size(),
            grant_scanner_request_floor: default_grant_scanner_request_floor(),
            grant_scanner_request_floor_min_lag_ms: default_grant_scanner_request_floor_min_lag_ms(
            ),
            grant_scanner_request_noted_max_keys: default_grant_scanner_request_noted_max_keys(),
            grant_scanner_request_floor_rebuild_interval_ms:
                default_grant_scanner_request_floor_rebuild_interval_ms(),
            floating_refresh_stale_ms: default_floating_refresh_stale_ms(),
            floating_refresh_stale_max_ms: default_floating_refresh_stale_max_ms(),
            broker_tombstone_revive_after_generations:
                default_broker_tombstone_revive_after_generations(),
            broker_full_rescan_interval_ms: default_broker_full_rescan_interval_ms(),
            broker_keyed_read_min_lag_ms: default_broker_keyed_read_min_lag_ms(),
            broker_keyed_read_max_keys: default_broker_keyed_read_max_keys(),
            lease_reaper_full_scan_interval_ms: default_lease_reaper_full_scan_interval_ms(),
            completed_job_expire_s: None,
            terminal_job_expire_s: None,
            periodic_full_compaction_s: None,
            periodic_full_compaction_slot_s: default_periodic_full_compaction_slot_s(),
            count_from_status_counters: default_count_from_status_counters(),
            enqueue_time_index_backfill: EnqueueTimeIndexBackfillConfig::default(),
            drain_rows: DrainRowsConfig::default(),
            slatedb: None,
            memory_cache: None,
        }
    }
}

/// Configuration for SlateDB's in-memory caches.
///
/// SlateDB maintains two separate in-memory caches:
/// - **block_cache**: Caches data blocks read from SST files. Larger values reduce
///   I/O for point lookups and scans over recently-accessed data.
/// - **meta_cache**: Caches SST index blocks and bloom filters. Larger values avoid
///   re-reading and re-parsing SST indexes on each scan, which can be a significant
///   CPU cost for scan-heavy workloads.
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct MemoryCacheConfig {
    /// Size of the block cache in bytes. Defaults to 536870912 (512 MB).
    pub block_cache_bytes: Option<u64>,
    /// Size of the meta cache (SST indexes and bloom filters) in bytes.
    /// Defaults to 134217728 (128 MB).
    pub meta_cache_bytes: Option<u64>,
}

/// Configuration for a separate WAL object store
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct WalConfig {
    pub backend: Backend,
    /// May contain "%shard%" placeholder that will be replaced with the shard number
    pub path: String,
}

impl WalConfig {
    /// Returns true if the WAL is stored on local filesystem (as opposed to object storage).
    /// Local WAL storage requires special handling on close to ensure durability.
    pub fn is_local_storage(&self) -> bool {
        matches!(self.backend, Backend::Fs)
    }
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct ServerConfig {
    #[serde(default = "default_grpc_addr")]
    pub grpc_addr: String, // e.g. 127.0.0.1:7450
    /// Enable development mode features like ResetShards RPC.
    /// WARNING: This allows destructive operations and should never be enabled in production.
    #[serde(default)]
    pub dev_mode: bool,
    /// Maximum allowed execution time for a single SQL statement, in milliseconds.
    /// Defaults to 5000ms (5s). Set to 0 to disable statement timeout.
    #[serde(default = "default_statement_timeout_ms")]
    pub statement_timeout_ms: Option<u64>,
    /// Cap on the in-memory Arrow size (`RecordBatch::get_array_memory_size`,
    /// summed across result batches) of a single unary `Query` result set. This
    /// is an approximation of, not an exact bound on, the MessagePack-serialized
    /// wire size — per-row serialization repeats column names, so a very wide,
    /// short-value result can serialize somewhat larger than it measures here.
    /// Keep it comfortably below the gRPC message wall (`MAX_GRPC_MESSAGE_SIZE`)
    /// so a breach returns a `RESOURCE_EXHAUSTED` "add a LIMIT" hint rather than
    /// an opaque encoder error. Enforced before the MessagePack copy. Defaults to
    /// 64 MiB. Set to 0 to disable. Does not apply to `QueryArrow`, which streams.
    #[serde(default = "default_max_result_bytes")]
    pub max_result_bytes: usize,
    /// Maximum number of SQL statements allowed to execute concurrently against
    /// a single shard. Excess statements are rejected immediately with
    /// `RESOURCE_EXHAUSTED` (clients back off and retry). Defaults to 8. Set to
    /// 0 to disable admission control.
    #[serde(default = "default_max_concurrent_statements")]
    pub max_concurrent_statements: usize,
    /// Statements whose wall-clock execution exceeds this many milliseconds are
    /// logged at WARN with their tenant, timing, and (truncated) SQL. Defaults
    /// to 1000ms. Set to 0 to disable slow-query logging.
    #[serde(default = "default_slow_query_log_ms")]
    pub slow_query_log_ms: u64,
    /// Shared secret for gRPC authentication. When set, all incoming gRPC
    /// requests must include this token as a Bearer token in the `authorization`
    /// metadata header. When unset (default), authentication is disabled.
    /// Supports environment variable expansion, e.g. `${SILO_AUTH_TOKEN}`.
    #[serde(default)]
    pub auth_token: Option<String>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            grpc_addr: default_grpc_addr(),
            dev_mode: false,
            statement_timeout_ms: default_statement_timeout_ms(),
            max_result_bytes: default_max_result_bytes(),
            max_concurrent_statements: default_max_concurrent_statements(),
            slow_query_log_ms: default_slow_query_log_ms(),
            auth_token: None,
        }
    }
}

impl ServerConfig {
    pub fn statement_timeout(&self) -> Option<Duration> {
        self.statement_timeout_ms.and_then(|timeout_ms| {
            if timeout_ms == 0 {
                None
            } else {
                Some(Duration::from_millis(timeout_ms))
            }
        })
    }

    /// Result-size cap in bytes, or `None` when disabled (`max_result_bytes == 0`).
    pub fn max_result_bytes(&self) -> Option<usize> {
        (self.max_result_bytes != 0).then_some(self.max_result_bytes)
    }

    /// Per-shard concurrent statement limit, or `None` when disabled
    /// (`max_concurrent_statements == 0`).
    pub fn max_concurrent_statements(&self) -> Option<usize> {
        (self.max_concurrent_statements != 0).then_some(self.max_concurrent_statements)
    }

    /// Slow-query log threshold, or `None` when disabled (`slow_query_log_ms == 0`).
    pub fn slow_query_log_threshold(&self) -> Option<Duration> {
        (self.slow_query_log_ms != 0).then(|| Duration::from_millis(self.slow_query_log_ms))
    }
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct WebUiConfig {
    /// Enable web UI server
    #[serde(default = "default_webui_enabled")]
    pub enabled: bool,
    /// Web UI listen address (e.g., "127.0.0.1:8080")
    #[serde(default = "default_webui_addr")]
    pub addr: String,
}

impl Default for WebUiConfig {
    fn default() -> Self {
        Self {
            enabled: default_webui_enabled(),
            addr: default_webui_addr(),
        }
    }
}

fn default_webui_enabled() -> bool {
    true
}

fn default_webui_addr() -> String {
    "127.0.0.1:8080".to_string()
}

/// Coordination backend type
#[derive(Debug, Deserialize, Serialize, Clone, Default, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum CoordinationBackend {
    /// No coordination - single node mode for local development
    #[default]
    None,
    /// etcd-based distributed coordination
    Etcd,
    /// Kubernetes Lease-based coordination
    K8s,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct CoordinationConfig {
    /// Which coordination backend to use
    #[serde(default)]
    pub backend: CoordinationBackend,

    /// Cluster prefix for namespacing coordination keys/leases
    #[serde(default = "default_cluster_prefix")]
    pub cluster_prefix: String,

    /// Lease TTL in seconds (applies to etcd and k8s backends)
    #[serde(default = "default_lease_ttl_secs")]
    pub lease_ttl_secs: i64,

    /// Initial number of shards to create when bootstrapping a new cluster.
    /// This is only used during cluster initialization - once the cluster is
    /// created, the shard count is stored in the coordination backend and
    /// this config value is ignored. Default: 8.
    #[serde(default = "default_initial_shard_count")]
    pub initial_shard_count: u32,

    /// The gRPC address that other nodes should use to connect to this node.
    /// If not set, falls back to server.grpc_addr.
    ///
    /// This is useful when the bind address (e.g., 0.0.0.0:7450) differs from
    /// the routable address (e.g., pod-ip:7450 or service-name:7450).
    ///
    /// In Kubernetes, this should typically be set to the pod IP or a headless
    /// service DNS name like "$(POD_NAME).my-service.$(NAMESPACE).svc.cluster.local:7450".
    #[serde(default)]
    pub advertised_grpc_addr: Option<String>,

    // ---- etcd-specific settings ----
    /// List of etcd endpoints, e.g. ["http://127.0.0.1:2379"]
    #[serde(default = "default_etcd_endpoints")]
    pub etcd_endpoints: Vec<String>,

    // ---- k8s-specific settings ----
    /// Kubernetes namespace for Lease objects (default: "default")
    #[serde(default = "default_k8s_namespace")]
    pub k8s_namespace: String,

    /// Placement rings this node participates in.
    /// Empty list means node only participates in the default ring.
    /// To participate in both default and named rings, explicitly include "default".
    #[serde(default)]
    pub placement_rings: Vec<String>,

    /// Stable node identity for this silo instance.
    /// If not set, a random UUID is generated on each startup.
    ///
    /// For Kubernetes StatefulSet deployments with permanent shard leases,
    /// set this to the pod name (e.g., `node_id = "${POD_NAME}"`) so that
    /// a restarted pod re-acquires its own leases automatically.
    #[serde(default)]
    pub node_id: Option<String>,
}

impl Default for CoordinationConfig {
    fn default() -> Self {
        Self {
            backend: CoordinationBackend::default(),
            cluster_prefix: default_cluster_prefix(),
            lease_ttl_secs: default_lease_ttl_secs(),
            initial_shard_count: default_initial_shard_count(),
            advertised_grpc_addr: None,
            etcd_endpoints: default_etcd_endpoints(),
            k8s_namespace: default_k8s_namespace(),
            placement_rings: Vec::new(),
            node_id: None,
        }
    }
}

fn default_initial_shard_count() -> u32 {
    8
}

fn default_cluster_prefix() -> String {
    "silo".to_string()
}

fn default_lease_ttl_secs() -> i64 {
    10
}

fn default_k8s_namespace() -> String {
    "default".to_string()
}

#[derive(Debug, Deserialize, Serialize, Clone, Default)]
pub struct TenancyConfig {
    #[serde(default)]
    pub enabled: bool,
}

fn default_etcd_endpoints() -> Vec<String> {
    vec!["http://127.0.0.1:2379".to_string()]
}

fn default_grpc_addr() -> String {
    "127.0.0.1:7450".to_string()
}

fn default_statement_timeout_ms() -> Option<u64> {
    Some(5_000)
}

fn default_max_result_bytes() -> usize {
    64 * 1024 * 1024
}

fn default_max_concurrent_statements() -> usize {
    8
}

fn default_slow_query_log_ms() -> u64 {
    1_000
}

fn default_count_from_status_counters() -> bool {
    true
}

fn default_periodic_full_compaction_slot_s() -> u64 {
    60
}

fn default_enqueue_time_index_backfill_batch_size() -> usize {
    256
}

fn default_enqueue_time_index_backfill_pause_ms() -> u64 {
    10
}

/// Settings for the per-shard sweep that backfills the listing indexes for
/// jobs created before they existed: the enqueue-time index
/// (`IDX_ENQUEUE_TIME`, version 1), the status-segmented enqueue-time
/// index (`IDX_STATUS_ENQUEUE_TIME`, version 2), and the enqueue time
/// carried in each metadata index entry (`IDX_METADATA`, version 3), and the
/// moved-start list (`IDX_MOVED_START`, version 4). The
/// sweep checkpoints its progress and records the version it completed in a
/// marker; the query engine serves a listing from an index only on shards
/// whose marker is at or above that index's version.
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct EnqueueTimeIndexBackfillConfig {
    /// When true, a shard whose marker is below the target version runs the
    /// sweep in the background after opening. Defaults to false; enabling
    /// it is the rollout step for index-served listings.
    #[serde(default)]
    pub enabled: bool,
    /// When true, the target version is 2 and the sweep also builds the
    /// status-segmented index. Defaults to false, which targets version 1.
    /// Every binary that can own a shard must maintain the status-segmented
    /// index on each status transition before this is turned on, so the
    /// rollout is a deploy followed by this flag.
    #[serde(default)]
    pub status_index: bool,
    /// When true, the target version is 3 and the sweep also writes each
    /// job's enqueue time into its metadata index entries, so a
    /// metadata-filtered listing of ids and enqueue times is served from
    /// the index alone. Implies `status_index`. Defaults to false. Every
    /// binary that can own a shard must write the enqueue time into new
    /// metadata entries before this is turned on.
    #[serde(default)]
    pub metadata_index: bool,
    /// When true, the target version is 4 and the sweep also builds the
    /// moved-start list, so a Waiting or Scheduled listing reads the
    /// first-attempt jobs on its side of the clock instead of walking every
    /// first attempt. Implies `metadata_index`. Defaults to false. Every
    /// binary that can own a shard must maintain the moved-start list on each
    /// status transition before this is turned on.
    ///
    /// While false, a shard opens at version 3 at most: a version-4 marker is
    /// rewritten as version 3 and a version-4 sweep's checkpoint is deleted.
    /// Before running a binary that does not maintain the list, turn this off
    /// and reopen every shard; turning it on again sweeps each shard back to
    /// version 4.
    #[serde(default)]
    pub moved_start_list: bool,
    /// Rows the sweep examines per transaction. Defaults to 256.
    #[serde(default = "default_enqueue_time_index_backfill_batch_size")]
    pub batch_size: usize,
    /// Pause between batches, in milliseconds, to keep the sweep from
    /// crowding out foreground writes. Defaults to 10.
    #[serde(default = "default_enqueue_time_index_backfill_pause_ms")]
    pub pause_ms: u64,
}

/// Drain rows: a copy of each non-terminal job's status and info rows keyed
/// by enqueue time, which the grant scanner, dequeue and attempt completion
/// read in place of the rows stored under the job id (see
/// [`crate::drain_rows`]).
///
/// A drain row is only as good as its last writer: a shard owner that does
/// not write them leaves the rows of every job it touches stale. The two
/// settings are turned on in order across the whole cluster:
///
/// 1. `write` on every node. Each owner writes drain rows from then on;
///    nothing reads them.
/// 2. `read` on every node, once no node runs without `write`. Each shard
///    sweeps once, writing the rows of jobs that predate `write` and
///    deleting rows no live job backs, records a completion marker, and
///    reads drain rows from then on.
///
/// A shard opened with `read` off deletes its marker and sweep checkpoint,
/// so the next owner with `read` on sweeps again before it reads. Before
/// running a binary or a setting that does not write drain rows, turn
/// `read` off and reopen every shard.
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct DrainRowsConfig {
    /// When true, every status and job-info write also writes the job's
    /// drain rows. Defaults to false.
    #[serde(default)]
    pub write: bool,
    /// When true, a shard without a completion marker runs the sweep in the
    /// background after opening, and a shard with one reads drain rows.
    /// Implies `write`. Defaults to false.
    #[serde(default)]
    pub read: bool,
    /// Rows the sweep examines per transaction. Defaults to 256.
    #[serde(default = "default_enqueue_time_index_backfill_batch_size")]
    pub batch_size: usize,
    /// Pause between batches, in milliseconds, to keep the sweep from
    /// crowding out foreground writes. Defaults to 10.
    #[serde(default = "default_enqueue_time_index_backfill_pause_ms")]
    pub pause_ms: u64,
}

impl DrainRowsConfig {
    /// Whether this owner writes drain rows.
    pub fn writes(&self) -> bool {
        self.write || self.read
    }
}

impl Default for DrainRowsConfig {
    fn default() -> Self {
        Self {
            write: false,
            read: false,
            batch_size: default_enqueue_time_index_backfill_batch_size(),
            pause_ms: default_enqueue_time_index_backfill_pause_ms(),
        }
    }
}

impl EnqueueTimeIndexBackfillConfig {
    /// The listing-index version the sweep drives a shard to.
    pub fn target_version(&self) -> u8 {
        if self.moved_start_list {
            crate::job_store_shard::MOVED_START_LIST_VERSION
        } else if self.metadata_index {
            crate::job_store_shard::METADATA_ENQUEUE_TIME_INDEX_VERSION
        } else if self.status_index {
            crate::job_store_shard::STATUS_ENQUEUE_TIME_INDEX_VERSION
        } else {
            crate::job_store_shard::ENQUEUE_TIME_INDEX_VERSION
        }
    }
}

impl Default for EnqueueTimeIndexBackfillConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            status_index: false,
            metadata_index: false,
            moved_start_list: false,
            batch_size: default_enqueue_time_index_backfill_batch_size(),
            pause_ms: default_enqueue_time_index_backfill_pause_ms(),
        }
    }
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct DatabaseConfig {
    pub name: String,
    pub backend: Backend,
    pub path: String,
    /// Optional separate WAL storage configuration.
    /// If not set, WAL uses the same backend/path as the main store.
    #[serde(default)]
    pub wal: Option<WalConfig>,
    /// Whether to flush WAL data to object storage (SSTs) before closing the shard.
    /// When true and a separate local WAL is configured, closing the shard will:
    /// 1. Flush all memtable data to SSTs in object storage
    /// 2. Close the database
    /// 3. Delete the local WAL directory
    ///
    /// This ensures durability and allows the shard to be reopened elsewhere.
    /// Defaults to true when WAL is configured.
    #[serde(default = "default_apply_wal_on_close")]
    pub apply_wal_on_close: bool,
    /// Interval in seconds for the counter reconciliation background task.
    /// `None` disables the task; `Some(n)` runs it every `n` seconds. See
    /// `DatabaseTemplate::counter_reconciliation_seconds` for details.
    #[serde(default)]
    pub counter_reconciliation_seconds: Option<u64>,
    /// When true, eagerly scan every concurrency holder into the in-memory
    /// cache at startup. See `DatabaseTemplate::hydrate_all_at_startup` for
    /// details. Defaults to false.
    #[serde(default = "default_hydrate_all_at_startup")]
    pub hydrate_all_at_startup: bool,
    /// Max grants the grant scanner commits per `process_grants` pass. See
    /// `DatabaseTemplate::grant_scanner_batch_size` for details. Defaults to 256.
    #[serde(default = "default_grant_scanner_batch_size")]
    pub grant_scanner_batch_size: usize,
    /// Max in-flight status lookups the grant scanner buffers per pass. See
    /// `DatabaseTemplate::grant_scanner_buffer_size` for details. Defaults to 64.
    #[serde(default = "default_grant_scanner_buffer_size")]
    pub grant_scanner_buffer_size: usize,
    /// Max per-queue `process_grants` passes the grant scanner runs concurrently.
    /// See `DatabaseTemplate::grant_scanner_concurrency` for details. Defaults to 8.
    #[serde(default = "default_grant_scanner_concurrency")]
    pub grant_scanner_concurrency: usize,
    /// Max cold-lane entries merged per drain iteration. See
    /// `DatabaseTemplate::grant_scanner_cold_batch_size` for details. Defaults to 64.
    #[serde(default = "default_grant_scanner_cold_batch_size")]
    pub grant_scanner_cold_batch_size: usize,
    /// Max requester-counter keys walked per reconcile tick. See
    /// `DatabaseTemplate::concurrency_reconcile_scan_slice` for details.
    /// Defaults to 20000.
    #[serde(default = "default_concurrency_reconcile_scan_slice")]
    pub concurrency_reconcile_scan_slice: usize,
    /// Max hydrated queues scanned per holder-drift tick. See
    /// `DatabaseTemplate::holder_drift_scan_slice` for details. Defaults to 5000.
    #[serde(default = "default_holder_drift_scan_slice")]
    pub holder_drift_scan_slice: usize,
    /// Max durable holder rows walked per orphan sweep tick. See
    /// `DatabaseTemplate::orphan_holder_sweep_slice` for details. Defaults to 5000.
    #[serde(default = "default_orphan_holder_sweep_slice")]
    pub orphan_holder_sweep_slice: usize,
    /// Minimum holder age before the orphan sweep classifies it. See
    /// `DatabaseTemplate::orphan_holder_grace_ms` for details. Defaults to 60000.
    #[serde(default = "default_orphan_holder_grace_ms")]
    pub orphan_holder_grace_ms: u64,
    /// Holder age past which the orphan sweep purges a lease-less holder. See
    /// `DatabaseTemplate::orphan_holder_stale_ms` for details. Defaults to
    /// 86400000; zero disables the rule.
    #[serde(default = "default_orphan_holder_stale_ms")]
    pub orphan_holder_stale_ms: u64,
    /// Minimum next-hop backlog before the scanner defers a candidate. See
    /// `DatabaseTemplate::grant_scanner_next_hop_skip_min_backlog` for details.
    /// Defaults to 1024; 0 disables.
    #[serde(default = "default_grant_scanner_next_hop_skip_min_backlog")]
    pub grant_scanner_next_hop_skip_min_backlog: u64,
    /// Whether new concurrency queue waiters are ordered by priority, then
    /// start time. See `DatabaseTemplate::concurrency_request_priority_order`
    /// for details. Defaults to false.
    #[serde(default)]
    pub concurrency_request_priority_order: bool,
    /// Fraction of queue capacity the scanner leaves for immediate grants. See
    /// `DatabaseTemplate::grant_scanner_live_headroom_fraction` for details.
    /// Defaults to 0.0.
    #[serde(default = "default_grant_scanner_live_headroom_fraction")]
    pub grant_scanner_live_headroom_fraction: f64,
    /// Max grants per durable commit chunk in a `process_grants` pass. See
    /// `DatabaseTemplate::grant_scanner_commit_chunk_size` for details.
    /// Defaults to 16.
    #[serde(default = "default_grant_scanner_commit_chunk_size")]
    pub grant_scanner_commit_chunk_size: usize,
    /// Whether grant scanner passes start at a queue's request floor. See
    /// `DatabaseTemplate::grant_scanner_request_floor` for details. Defaults
    /// to true.
    #[serde(default = "default_grant_scanner_request_floor")]
    pub grant_scanner_request_floor: bool,
    /// Start time (ms) under the floor within which a write lowers it. See
    /// `DatabaseTemplate::grant_scanner_request_floor_min_lag_ms` for
    /// details. Defaults to 1000.
    #[serde(default = "default_grant_scanner_request_floor_min_lag_ms")]
    pub grant_scanner_request_floor_min_lag_ms: u64,
    /// Most request keys a queue keeps noted below its request floor. See
    /// `DatabaseTemplate::grant_scanner_request_noted_max_keys` for details.
    /// Defaults to 4096.
    #[serde(default = "default_grant_scanner_request_noted_max_keys")]
    pub grant_scanner_request_noted_max_keys: usize,
    /// How long (ms) a queue's request floor is used before it is dropped.
    /// See `DatabaseTemplate::grant_scanner_request_floor_rebuild_interval_ms`
    /// for details. Defaults to 60000.
    #[serde(default = "default_grant_scanner_request_floor_rebuild_interval_ms")]
    pub grant_scanner_request_floor_rebuild_interval_ms: u64,
    /// How long (ms) an outstanding floating limit refresh is trusted. See
    /// `DatabaseTemplate::floating_refresh_stale_ms` for details. Defaults
    /// to 60000.
    #[serde(default = "default_floating_refresh_stale_ms")]
    pub floating_refresh_stale_ms: u64,
    /// Cap (ms) on the stale window after consecutive stale resets. See
    /// `DatabaseTemplate::floating_refresh_stale_max_ms` for details.
    /// Defaults to 3600000.
    #[serde(default = "default_floating_refresh_stale_max_ms")]
    pub floating_refresh_stale_max_ms: u64,
    /// Scan generations an ack tombstone may suppress a re-observed task key.
    /// See `DatabaseTemplate::broker_tombstone_revive_after_generations` for
    /// details. Defaults to 64.
    #[serde(default = "default_broker_tombstone_revive_after_generations")]
    pub broker_tombstone_revive_after_generations: u64,
    /// How often (ms) a broker scan reads its whole task group range. See
    /// `DatabaseTemplate::broker_full_rescan_interval_ms` for details.
    /// Defaults to 60000.
    #[serde(default = "default_broker_full_rescan_interval_ms")]
    pub broker_full_rescan_interval_ms: u64,
    /// How far (ms) behind the current time a task row's start time has to
    /// be for the broker to read the row by its key. See
    /// `DatabaseTemplate::broker_keyed_read_min_lag_ms` for details.
    /// Defaults to 1000.
    #[serde(default = "default_broker_keyed_read_min_lag_ms")]
    pub broker_keyed_read_min_lag_ms: u64,
    /// How many task keys a broker holds for reading by key. See
    /// `DatabaseTemplate::broker_keyed_read_max_keys` for details. Defaults
    /// to 8192.
    #[serde(default = "default_broker_keyed_read_max_keys")]
    pub broker_keyed_read_max_keys: u64,
    /// How often (ms) the lease reaper scans the shard's whole lease range.
    /// See `DatabaseTemplate::lease_reaper_full_scan_interval_ms` for
    /// details. Defaults to 60000.
    #[serde(default = "default_lease_reaper_full_scan_interval_ms")]
    pub lease_reaper_full_scan_interval_ms: u64,
    /// TTL (seconds) applied to Succeeded jobs' associated records. See
    /// `DatabaseTemplate::completed_job_expire_s` for details.
    #[serde(default)]
    pub completed_job_expire_s: Option<u64>,
    /// TTL (seconds) applied to non-success terminal jobs' associated records.
    /// See `DatabaseTemplate::terminal_job_expire_s` for details.
    #[serde(default)]
    pub terminal_job_expire_s: Option<u64>,
    /// When true, unfiltered per-tenant `SELECT COUNT(*) FROM jobs WHERE
    /// tenant = ...` statements are answered from the transactionally-maintained
    /// per-status counters (O(#statuses) reads) instead of walking the whole
    /// status index. Counts share the same freshness contract as the
    /// `tenant_counts` table (may lag TTL-compacted rows until the counter
    /// reconciler runs). Defaults to true; set false to force exact scan-based
    /// counting.
    #[serde(default = "default_count_from_status_counters")]
    pub count_from_status_counters: bool,
    /// One-shot backfill of the enqueue-time index for pre-existing jobs.
    /// See `EnqueueTimeIndexBackfillConfig`; disabled by default.
    #[serde(default)]
    pub enqueue_time_index_backfill: EnqueueTimeIndexBackfillConfig,
    /// Drain rows: enqueue-ordered copies of each non-terminal job's status
    /// and info rows. See `DrainRowsConfig`; off by default.
    #[serde(default)]
    pub drain_rows: DrainRowsConfig,
    /// Optional SlateDB-specific settings for tuning database performance.
    /// If not specified, SlateDB defaults are used. When partially specified,
    /// unspecified fields use SlateDB defaults.
    /// See <https://docs.rs/slatedb/latest/slatedb/config/struct.Settings.html> for all options.
    #[serde(default, deserialize_with = "deserialize_slatedb_settings")]
    pub slatedb: Option<slatedb::config::Settings>,
    /// Optional in-memory cache size configuration for SlateDB.
    /// Controls the sizes of the block cache (data blocks) and meta cache
    /// (SST indexes and bloom filters). If not specified, SlateDB defaults are used
    /// (512 MB for block cache, 128 MB for meta cache).
    #[serde(default)]
    pub memory_cache: Option<MemoryCacheConfig>,
}

impl Default for DatabaseConfig {
    fn default() -> Self {
        Self {
            name: "shard".to_string(),
            backend: Backend::default(),
            path: "/tmp/silo-shard".to_string(),
            wal: None,
            apply_wal_on_close: default_apply_wal_on_close(),
            counter_reconciliation_seconds: None,
            hydrate_all_at_startup: default_hydrate_all_at_startup(),
            grant_scanner_batch_size: default_grant_scanner_batch_size(),
            grant_scanner_buffer_size: default_grant_scanner_buffer_size(),
            grant_scanner_concurrency: default_grant_scanner_concurrency(),
            grant_scanner_cold_batch_size: default_grant_scanner_cold_batch_size(),
            concurrency_reconcile_scan_slice: default_concurrency_reconcile_scan_slice(),
            holder_drift_scan_slice: default_holder_drift_scan_slice(),
            orphan_holder_sweep_slice: default_orphan_holder_sweep_slice(),
            orphan_holder_grace_ms: default_orphan_holder_grace_ms(),
            orphan_holder_stale_ms: default_orphan_holder_stale_ms(),
            grant_scanner_next_hop_skip_min_backlog:
                default_grant_scanner_next_hop_skip_min_backlog(),
            concurrency_request_priority_order: false,
            grant_scanner_live_headroom_fraction: default_grant_scanner_live_headroom_fraction(),
            grant_scanner_commit_chunk_size: default_grant_scanner_commit_chunk_size(),
            grant_scanner_request_floor: default_grant_scanner_request_floor(),
            grant_scanner_request_floor_min_lag_ms: default_grant_scanner_request_floor_min_lag_ms(
            ),
            grant_scanner_request_noted_max_keys: default_grant_scanner_request_noted_max_keys(),
            grant_scanner_request_floor_rebuild_interval_ms:
                default_grant_scanner_request_floor_rebuild_interval_ms(),
            floating_refresh_stale_ms: default_floating_refresh_stale_ms(),
            floating_refresh_stale_max_ms: default_floating_refresh_stale_max_ms(),
            broker_tombstone_revive_after_generations:
                default_broker_tombstone_revive_after_generations(),
            broker_full_rescan_interval_ms: default_broker_full_rescan_interval_ms(),
            broker_keyed_read_min_lag_ms: default_broker_keyed_read_min_lag_ms(),
            broker_keyed_read_max_keys: default_broker_keyed_read_max_keys(),
            lease_reaper_full_scan_interval_ms: default_lease_reaper_full_scan_interval_ms(),
            completed_job_expire_s: None,
            terminal_job_expire_s: None,
            count_from_status_counters: default_count_from_status_counters(),
            enqueue_time_index_backfill: EnqueueTimeIndexBackfillConfig::default(),
            drain_rows: DrainRowsConfig::default(),
            slatedb: None,
            memory_cache: None,
        }
    }
}

#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(rename_all = "lowercase")]
pub enum Backend {
    Fs,
    S3,
    Gcs,
    Memory,
    Url,
    /// Turmoil simulated filesystem for deterministic simulation testing.
    /// Only available when the `dst` feature is enabled.
    #[cfg(feature = "dst")]
    TurmoilFs,
}

impl Default for Backend {
    /// In-memory backend is the natural default for tests and benches; production
    /// deployments specify `backend` explicitly via TOML, which still requires the
    /// field (no `#[serde(default)]` is added).
    fn default() -> Self {
        Backend::Memory
    }
}

impl Backend {
    /// Returns true for backends that store data on a local filesystem.
    pub fn is_local_fs(&self) -> bool {
        match self {
            Backend::Fs => true,
            #[cfg(feature = "dst")]
            Backend::TurmoilFs => true,
            _ => false,
        }
    }
}

/// Expand environment variables in a string.
///
/// Supports two syntaxes:
/// - `${VAR}` - expands to the value of VAR, or empty string if not set
/// - `${VAR:-default}` - expands to the value of VAR, or "default" if not set
///
/// This is useful for Kubernetes deployments where you need to inject
/// values like pod IP via the Downward API.
fn expand_env_vars(input: &str) -> Cow<'_, str> {
    use std::env;

    // Quick check: if no `${` exists, return as-is
    if !input.contains("${") {
        return Cow::Borrowed(input);
    }

    let mut result = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();

    while let Some(c) = chars.next() {
        if c == '$' && chars.peek() == Some(&'{') {
            chars.next(); // consume '{'

            // Find the closing '}'
            let mut var_content = String::new();
            let mut found_close = false;
            for ch in chars.by_ref() {
                if ch == '}' {
                    found_close = true;
                    break;
                }
                var_content.push(ch);
            }

            if found_close {
                // Check for default value syntax: VAR:-default
                let (var_name, default_value) = if let Some(pos) = var_content.find(":-") {
                    (&var_content[..pos], Some(&var_content[pos + 2..]))
                } else {
                    (var_content.as_str(), None)
                };

                match env::var(var_name) {
                    Ok(val) => result.push_str(&val),
                    Err(_) => {
                        if let Some(default) = default_value {
                            result.push_str(default);
                        }
                        // If no default and var not set, expand to empty string
                    }
                }
            } else {
                // Malformed: no closing brace, output as-is
                result.push('$');
                result.push('{');
                result.push_str(&var_content);
            }
        } else {
            result.push(c);
        }
    }

    Cow::Owned(result)
}

impl AppConfig {
    pub fn load(path: Option<&Path>) -> anyhow::Result<Self> {
        let default = Self {
            server: ServerConfig::default(),
            coordination: CoordinationConfig::default(),
            tenancy: TenancyConfig { enabled: false },
            gubernator: GubernatorSettings::default(),
            webui: WebUiConfig::default(),
            logging: LoggingConfig::default(),
            metrics: MetricsConfig::default(),
            database: DatabaseTemplate {
                // Override the test-friendly Memory default with Fs for production fallback.
                backend: Backend::Fs,
                ..Default::default()
            },
        };

        match path {
            Some(p) => {
                let data = fs::read_to_string(p)?;
                // Expand environment variables in the config file before parsing.
                // This allows using ${VAR} or ${VAR:-default} syntax in config values.
                let expanded = expand_env_vars(&data);
                let cfg: Self = toml::from_str(&expanded)?;
                Ok(cfg)
            }
            None => Ok(default),
        }
    }
}

impl GubernatorSettings {
    /// Convert settings to a GubernatorConfig if an address is configured
    pub fn to_config(&self) -> Option<crate::gubernator::GubernatorConfig> {
        self.address
            .as_ref()
            .map(|addr| crate::gubernator::GubernatorConfig {
                address: addr.clone(),
                coalesce_interval_ms: self.coalesce_interval_ms,
                max_batch_size: self.max_batch_size,
                connect_timeout_ms: self.connect_timeout_ms,
                request_timeout_ms: self.request_timeout_ms,
            })
    }
}

/// Expand environment variables in a string (public for testing).
///
/// See [`expand_env_vars`] for details.
#[doc(hidden)]
pub fn expand_env_vars_for_test(input: &str) -> String {
    expand_env_vars(input).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The value that makes every row lower the floor has to fit in a
    /// config file, where an integer is a signed 64-bit one.
    #[test]
    fn broker_keyed_read_min_lag_ms_takes_the_largest_toml_integer() {
        let db: DatabaseTemplate = toml::from_str(
            r#"
            backend = "memory"
            path = "/tmp/silo-%shard%"
            broker_keyed_read_min_lag_ms = 9223372036854775807
            "#,
        )
        .expect("the largest TOML integer should parse");
        assert_eq!(db.broker_keyed_read_min_lag_ms, i64::MAX as u64);

        toml::from_str::<DatabaseTemplate>(
            r#"
            backend = "memory"
            path = "/tmp/silo-%shard%"
            broker_keyed_read_min_lag_ms = 18446744073709551615
            "#,
        )
        .expect_err("u64::MAX is not a TOML integer");
    }

    #[test]
    fn periodic_full_compaction_s_defaults_to_none() {
        let db: DatabaseTemplate = toml::from_str(
            r#"
            backend = "memory"
            path = "/tmp/silo-%shard%"
            "#,
        )
        .expect("config without periodic_full_compaction_s should parse");
        assert_eq!(db.periodic_full_compaction_s, None);
    }

    #[test]
    fn periodic_full_compaction_s_parses_when_present() {
        let db: DatabaseTemplate = toml::from_str(
            r#"
            backend = "memory"
            path = "/tmp/silo-%shard%"
            periodic_full_compaction_s = 5
            "#,
        )
        .expect("config with periodic_full_compaction_s should parse");
        assert_eq!(db.periodic_full_compaction_s, Some(5));
    }

    #[test]
    fn periodic_full_compaction_slot_s_defaults_to_sixty() {
        let db: DatabaseTemplate = toml::from_str(
            r#"
            backend = "memory"
            path = "/tmp/silo-%shard%"
            periodic_full_compaction_s = 3600
            "#,
        )
        .expect("config without periodic_full_compaction_slot_s should parse");
        assert_eq!(db.periodic_full_compaction_slot_s, 60);
        let schedule = db
            .compaction_schedule()
            .expect("3600 s period with 60 s slots is valid")
            .expect("a period enables the schedule");
        assert_eq!(schedule.slot_count(), 60);
    }

    #[test]
    fn periodic_full_compaction_slot_s_parses_when_present() {
        let db: DatabaseTemplate = toml::from_str(
            r#"
            backend = "memory"
            path = "/tmp/silo-%shard%"
            periodic_full_compaction_s = 600
            periodic_full_compaction_slot_s = 30
            "#,
        )
        .expect("config with periodic_full_compaction_slot_s should parse");
        assert_eq!(db.periodic_full_compaction_slot_s, 30);
        let schedule = db
            .compaction_schedule()
            .expect("600 s period with 30 s slots is valid")
            .expect("a period enables the schedule");
        assert_eq!(schedule.slot_count(), 20);
    }

    #[test]
    fn compaction_schedule_is_disabled_without_a_period() {
        let db: DatabaseTemplate = toml::from_str(
            r#"
            backend = "memory"
            path = "/tmp/silo-%shard%"
            periodic_full_compaction_slot_s = 30
            "#,
        )
        .expect("slot length without a period should parse");
        assert_eq!(db.compaction_schedule(), Ok(None));
    }

    #[test]
    fn compaction_schedule_with_a_slot_that_does_not_divide_the_period_leaves_a_tail() {
        let db: DatabaseTemplate = toml::from_str(
            r#"
            backend = "memory"
            path = "/tmp/silo-%shard%"
            periodic_full_compaction_s = 100
            periodic_full_compaction_slot_s = 30
            "#,
        )
        .expect("non-dividing slot length should parse");
        let schedule = db
            .compaction_schedule()
            .expect("non-dividing slot length is accepted")
            .expect("a period enables the schedule");
        assert_eq!(schedule.slot_count(), 3);
        assert_eq!(schedule.tail_s(), 10);
    }

    #[test]
    fn compaction_schedule_rejects_a_zero_slot_length() {
        let db: DatabaseTemplate = toml::from_str(
            r#"
            backend = "memory"
            path = "/tmp/silo-%shard%"
            periodic_full_compaction_s = 100
            periodic_full_compaction_slot_s = 0
            "#,
        )
        .expect("zero slot length should parse");
        assert_eq!(
            db.compaction_schedule(),
            Err(crate::compaction_schedule::CompactionScheduleError::ZeroSlot)
        );
    }

    #[test]
    fn floating_refresh_settings_default_on_both_carriers() {
        let template: DatabaseTemplate = toml::from_str(
            r#"
            backend = "memory"
            path = "/tmp/silo-%shard%"
            "#,
        )
        .expect("template without refresh settings should parse");
        assert_eq!(template.floating_refresh_stale_ms, 60_000);
        assert_eq!(template.floating_refresh_stale_max_ms, 3_600_000);
        assert_eq!(template.broker_tombstone_revive_after_generations, 64);
        assert_eq!(template.broker_full_rescan_interval_ms, 60_000);
        assert_eq!(template.broker_keyed_read_min_lag_ms, 1_000);
        assert_eq!(template.broker_keyed_read_max_keys, 8_192);
        assert_eq!(template.lease_reaper_full_scan_interval_ms, 60_000);
        assert!(template.grant_scanner_request_floor);
        assert_eq!(template.grant_scanner_request_floor_min_lag_ms, 1_000);
        assert_eq!(template.grant_scanner_request_noted_max_keys, 4_096);
        assert_eq!(
            template.grant_scanner_request_floor_rebuild_interval_ms,
            60_000
        );

        let config: DatabaseConfig = toml::from_str(
            r#"
            name = "shard"
            backend = "memory"
            path = "/tmp/silo-shard"
            "#,
        )
        .expect("config without refresh settings should parse");
        assert_eq!(config.floating_refresh_stale_ms, 60_000);
        assert_eq!(config.floating_refresh_stale_max_ms, 3_600_000);
        assert_eq!(config.broker_tombstone_revive_after_generations, 64);
        assert_eq!(config.broker_full_rescan_interval_ms, 60_000);
        assert_eq!(config.broker_keyed_read_min_lag_ms, 1_000);
        assert_eq!(config.broker_keyed_read_max_keys, 8_192);
        assert_eq!(config.lease_reaper_full_scan_interval_ms, 60_000);
        assert!(config.grant_scanner_request_floor);
        assert_eq!(config.grant_scanner_request_floor_min_lag_ms, 1_000);
        assert_eq!(config.grant_scanner_request_noted_max_keys, 4_096);
        assert_eq!(
            config.grant_scanner_request_floor_rebuild_interval_ms,
            60_000
        );
    }
}
