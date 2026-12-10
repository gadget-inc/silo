#![allow(dead_code)]

use silo::gubernator::{MockGubernatorClient, RateLimitClient};
use silo::instrumented_db::InstrumentedDb;
use silo::job_store_shard::{JobStoreShard, OpenShardOptions};
use silo::settings::{Backend, DatabaseConfig};
use silo::shard_range::ShardRange;
use silo::storage::resolve_object_store;
use std::sync::Arc;
use std::time::Duration;

/// Create SlateDB settings with a fast flush interval for tests
pub fn fast_flush_slatedb_settings() -> slatedb::config::Settings {
    slatedb::config::Settings {
        flush_interval: Some(Duration::from_millis(10)),
        ..Default::default()
    }
}

/// Open a temp shard with a caller-chosen name, so captured log lines can be
/// attributed to the calling test even when unrelated tests log concurrently.
pub async fn open_temp_shard_with_name(
    name: &str,
    range: &ShardRange,
) -> (tempfile::TempDir, Arc<JobStoreShard>) {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = DatabaseConfig {
        name: name.to_string(),
        backend: Backend::Fs,
        path: tmp.path().to_string_lossy().to_string(),
        slatedb: Some(fast_flush_slatedb_settings()),
        ..Default::default()
    };
    let shard = JobStoreShard::open(&cfg, MockGubernatorClient::new_arc(), None, range.clone())
        .await
        .expect("open shard");
    (tmp, shard)
}

/// Factory for cross-node split tests: a shared DATA root with a PER-NODE WAL
/// root, all on the process-global Memory store (memoized by exact path
/// string). Two factories built with the same `root` but different `node`
/// share shard data while each keeps its own WAL -- like production nodes
/// over shared object storage with node-local WALs. A fully shared root
/// would share the WAL store too, making cross-node durability assertions
/// vacuous (a write stranded in the WAL would still be visible); fully
/// per-node roots would keep one node from seeing the other's shards at all.
pub fn make_shared_data_root_memory_factory(
    root: &str,
    node: &str,
) -> Arc<silo::factory::ShardFactory> {
    use silo::settings::{DatabaseTemplate, WalConfig};

    Arc::new(silo::factory::ShardFactory::new(
        DatabaseTemplate {
            backend: Backend::Memory,
            path: format!("{root}/data/%shard%"),
            wal: Some(WalConfig {
                backend: Backend::Memory,
                path: format!("{root}/wal-{node}/%shard%"),
            }),
            ..Default::default()
        },
        MockGubernatorClient::new_arc(),
        None,
    ))
}

// Helper: enforce a tight timeout for async tests likely to hang
#[macro_export]
macro_rules! with_timeout {
    ($ms:expr, $body:block) => {{
        tokio::time::timeout(std::time::Duration::from_millis($ms), async move { $body })
            .await
            .expect("test timed out")
    }};
}

pub fn parse_time_from_task_key(key: &str) -> Option<u64> {
    // Legacy: Accept both legacy and tenant-aware formats:
    // - tasks/{task_group}/{:020}/{:02}/{job_id}/{attempt}
    // - t/<tenant>/tasks/{task_group}/{:020}/{:02}/{job_id}/{attempt}
    if let Some(pos) = key.find("tasks/") {
        let after = &key[pos + "tasks/".len()..];
        // Skip the task_group part, then get the timestamp
        let parts: Vec<&str> = after.split('/').collect();
        if parts.len() >= 2 {
            // parts[0] = task_group, parts[1] = timestamp
            return parts[1].parse::<u64>().ok();
        }
    }
    None
}

/// Parse start time from a binary-encoded task key using storekey.
pub fn parse_time_from_binary_task_key(key: &[u8]) -> Option<u64> {
    let parsed = silo::keys::parse_task_key(key)?;
    Some(parsed.start_time_ms)
}

pub async fn open_temp_shard() -> (tempfile::TempDir, std::sync::Arc<JobStoreShard>) {
    let rate_limiter = MockGubernatorClient::new_arc();
    open_temp_shard_with_rate_limiter(rate_limiter).await
}

/// Open a temp shard wired to a fresh Metrics registry, returning both so tests
/// can read counter values directly without going through the Prometheus endpoint.
pub async fn open_temp_shard_with_metrics() -> (
    tempfile::TempDir,
    std::sync::Arc<JobStoreShard>,
    silo::metrics::Metrics,
) {
    let rate_limiter = MockGubernatorClient::new_arc();
    let tmp = tempfile::tempdir().unwrap();
    let cfg = DatabaseConfig {
        name: "test".to_string(),
        backend: Backend::Fs,
        path: tmp.path().to_string_lossy().to_string(),
        slatedb: Some(fast_flush_slatedb_settings()),
        ..Default::default()
    };
    let metrics = silo::metrics::init().expect("init metrics");
    let shard = JobStoreShard::open(
        &cfg,
        rate_limiter,
        Some(metrics.clone()),
        ShardRange::full(),
    )
    .await
    .expect("open shard");
    (tmp, shard, metrics)
}

/// Open a temp shard with both `completed_job_expire_s` and
/// `terminal_job_expire_s` set to the same value (in seconds). Lets cancel /
/// import / completion tests assert that terminal-job records carry the
/// expected row TTL without caring which terminal status each test produces.
pub async fn open_temp_shard_with_terminal_expire_s(
    expire_s: u64,
) -> (tempfile::TempDir, std::sync::Arc<JobStoreShard>) {
    let rate_limiter = MockGubernatorClient::new_arc();
    let tmp = tempfile::tempdir().unwrap();
    let cfg = DatabaseConfig {
        name: "test".to_string(),
        backend: Backend::Fs,
        path: tmp.path().to_string_lossy().to_string(),
        slatedb: Some(fast_flush_slatedb_settings()),
        completed_job_expire_s: Some(expire_s),
        terminal_job_expire_s: Some(expire_s),
        ..Default::default()
    };
    let shard = JobStoreShard::open(&cfg, rate_limiter, None, ShardRange::full())
        .await
        .expect("open shard");
    (tmp, shard)
}

/// Open a temp shard with *distinct* `completed_job_expire_s` and
/// `terminal_job_expire_s` values (in seconds). Lets tests assert that a
/// terminal status picks the correct TTL source — Succeeded → completed,
/// Failed/Cancelled → terminal — rather than conflating the two.
pub async fn open_temp_shard_with_split_expire_s(
    completed_expire_s: u64,
    terminal_expire_s: u64,
) -> (tempfile::TempDir, std::sync::Arc<JobStoreShard>) {
    let rate_limiter = MockGubernatorClient::new_arc();
    let tmp = tempfile::tempdir().unwrap();
    let cfg = DatabaseConfig {
        name: "test".to_string(),
        backend: Backend::Fs,
        path: tmp.path().to_string_lossy().to_string(),
        slatedb: Some(fast_flush_slatedb_settings()),
        completed_job_expire_s: Some(completed_expire_s),
        terminal_job_expire_s: Some(terminal_expire_s),
        ..Default::default()
    };
    let shard = JobStoreShard::open(&cfg, rate_limiter, None, ShardRange::full())
        .await
        .expect("open shard");
    (tmp, shard)
}

/// Open a temp shard with a custom periodic concurrency reconciliation interval.
pub async fn open_temp_shard_with_reconcile_interval_ms(
    interval_ms: u64,
) -> (tempfile::TempDir, std::sync::Arc<JobStoreShard>) {
    let rate_limiter = MockGubernatorClient::new_arc();
    let tmp = tempfile::tempdir().unwrap();
    let resolved = resolve_object_store(&Backend::Fs, tmp.path().to_string_lossy().as_ref())
        .expect("resolve fs object store");
    let shard = JobStoreShard::open_with_resolved_store(
        "test".to_string(),
        &resolved.canonical_path,
        OpenShardOptions {
            store: resolved.store,
            wal_store: None,
            wal_close_config: None,
            slatedb_settings: Some(fast_flush_slatedb_settings()),
            memory_cache: None,
            rate_limiter,
            metrics: None,
            concurrency_reconcile_interval: Duration::from_millis(interval_ms.max(1)),
            counter_reconciliation_seconds: None,
            hydrate_all_at_startup: false,
            grant_scanner: silo::concurrency::GrantScannerConfig::default(),
            concurrency_reconcile_scan_slice:
                silo::settings::DEFAULT_CONCURRENCY_RECONCILE_SCAN_SLICE,
            holder_drift_scan_slice: silo::settings::DEFAULT_HOLDER_DRIFT_SCAN_SLICE,
            orphan_holder_sweep_slice: silo::settings::DEFAULT_ORPHAN_HOLDER_SWEEP_SLICE,
            orphan_holder_grace_ms: silo::settings::DEFAULT_ORPHAN_HOLDER_GRACE_MS,
            orphan_holder_stale_ms: silo::settings::DEFAULT_ORPHAN_HOLDER_STALE_MS,
            completed_job_expire_s: None,
            terminal_job_expire_s: None,
            count_from_status_counters: true,
            floating_refresh_stale_ms: silo::settings::DEFAULT_FLOATING_REFRESH_STALE_MS,
            floating_refresh_stale_max_ms: silo::settings::DEFAULT_FLOATING_REFRESH_STALE_MAX_MS,
            broker_tombstone_revive_after_generations:
                silo::settings::DEFAULT_BROKER_TOMBSTONE_REVIVE_AFTER_GENERATIONS,
            broker_full_rescan_interval_ms: silo::settings::DEFAULT_BROKER_FULL_RESCAN_INTERVAL_MS,
            broker_keyed_read_min_lag_ms: silo::settings::DEFAULT_BROKER_KEYED_READ_MIN_LAG_MS,
            broker_keyed_read_max_keys: silo::settings::DEFAULT_BROKER_KEYED_READ_MAX_KEYS,
            lease_reaper_full_scan_interval_ms:
                silo::settings::DEFAULT_LEASE_REAPER_FULL_SCAN_INTERVAL_MS,
            enqueue_time_index_backfill: Default::default(),
            drain_rows: Default::default(),
        },
        ShardRange::full(),
    )
    .await
    .expect("open shard");
    (tmp, shard)
}

/// Open a temp shard with caller-supplied orphan sweep settings, a
/// concurrency reconcile interval, an optional metrics handle, and a tenant
/// range. Pass a short interval to observe the periodic sweep tick, or a long
/// one so `sweep_orphan_holders_for_test` is the only thing advancing sweep
/// state.
#[allow(dead_code)]
pub async fn open_temp_shard_with_orphan_sweep(
    sweep_slice: usize,
    grace_ms: u64,
    stale_ms: u64,
    reconcile_interval_ms: u64,
    metrics: Option<silo::metrics::Metrics>,
    range: ShardRange,
) -> (tempfile::TempDir, std::sync::Arc<JobStoreShard>) {
    let rate_limiter = MockGubernatorClient::new_arc();
    let tmp = tempfile::tempdir().unwrap();
    let resolved = resolve_object_store(&Backend::Fs, tmp.path().to_string_lossy().as_ref())
        .expect("resolve fs object store");
    let shard = JobStoreShard::open_with_resolved_store(
        "test".to_string(),
        &resolved.canonical_path,
        OpenShardOptions {
            store: resolved.store,
            wal_store: None,
            wal_close_config: None,
            slatedb_settings: Some(fast_flush_slatedb_settings()),
            memory_cache: None,
            rate_limiter,
            metrics,
            concurrency_reconcile_interval: Duration::from_millis(reconcile_interval_ms.max(1)),
            counter_reconciliation_seconds: None,
            hydrate_all_at_startup: false,
            grant_scanner: silo::concurrency::GrantScannerConfig::default(),
            concurrency_reconcile_scan_slice:
                silo::settings::DEFAULT_CONCURRENCY_RECONCILE_SCAN_SLICE,
            holder_drift_scan_slice: silo::settings::DEFAULT_HOLDER_DRIFT_SCAN_SLICE,
            orphan_holder_sweep_slice: sweep_slice,
            orphan_holder_grace_ms: grace_ms,
            orphan_holder_stale_ms: stale_ms,
            completed_job_expire_s: None,
            terminal_job_expire_s: None,
            count_from_status_counters: true,
            floating_refresh_stale_ms: silo::settings::DEFAULT_FLOATING_REFRESH_STALE_MS,
            floating_refresh_stale_max_ms: silo::settings::DEFAULT_FLOATING_REFRESH_STALE_MAX_MS,
            broker_tombstone_revive_after_generations:
                silo::settings::DEFAULT_BROKER_TOMBSTONE_REVIVE_AFTER_GENERATIONS,
            broker_full_rescan_interval_ms: silo::settings::DEFAULT_BROKER_FULL_RESCAN_INTERVAL_MS,
            broker_keyed_read_min_lag_ms: silo::settings::DEFAULT_BROKER_KEYED_READ_MIN_LAG_MS,
            broker_keyed_read_max_keys: silo::settings::DEFAULT_BROKER_KEYED_READ_MAX_KEYS,
            lease_reaper_full_scan_interval_ms:
                silo::settings::DEFAULT_LEASE_REAPER_FULL_SCAN_INTERVAL_MS,
            enqueue_time_index_backfill: Default::default(),
            drain_rows: Default::default(),
        },
        range,
    )
    .await
    .expect("open shard");
    (tmp, shard)
}

/// Open a temp shard with a custom grant scanner config (and metrics), for
/// tests exercising scanner tuning knobs like the next-hop skip threshold.
#[allow(dead_code)]
pub async fn open_temp_shard_with_grant_scanner_config(
    grant_scanner: silo::concurrency::GrantScannerConfig,
) -> (
    tempfile::TempDir,
    std::sync::Arc<JobStoreShard>,
    silo::metrics::Metrics,
) {
    open_temp_shard_with_grant_scanner_config_and_slatedb(
        grant_scanner,
        fast_flush_slatedb_settings(),
    )
    .await
}

/// Open a temp shard with a custom grant scanner config and SlateDB
/// settings (and metrics), for tests that commit often enough for the flush
/// interval to decide how long they run.
#[allow(dead_code)]
pub async fn open_temp_shard_with_grant_scanner_config_and_slatedb(
    grant_scanner: silo::concurrency::GrantScannerConfig,
    slatedb_settings: slatedb::config::Settings,
) -> (
    tempfile::TempDir,
    std::sync::Arc<JobStoreShard>,
    silo::metrics::Metrics,
) {
    open_temp_shard_with_grant_scanner_slatedb_and_reconcile_interval(
        grant_scanner,
        slatedb_settings,
        Duration::from_millis(silo::settings::DEFAULT_CONCURRENCY_RECONCILE_INTERVAL_MS),
    )
    .await
}

/// Open a temp shard with a custom grant scanner config, SlateDB settings
/// and concurrency reconcile interval (and metrics), for tests that run
/// every grant pass themselves and need the periodic reconcile tick to stay
/// out of the state they assert on.
#[allow(dead_code)]
pub async fn open_temp_shard_with_grant_scanner_slatedb_and_reconcile_interval(
    grant_scanner: silo::concurrency::GrantScannerConfig,
    slatedb_settings: slatedb::config::Settings,
    concurrency_reconcile_interval: Duration,
) -> (
    tempfile::TempDir,
    std::sync::Arc<JobStoreShard>,
    silo::metrics::Metrics,
) {
    let metrics = silo::metrics::init().expect("init metrics");
    let rate_limiter = MockGubernatorClient::new_arc();
    let tmp = tempfile::tempdir().unwrap();
    let resolved = resolve_object_store(&Backend::Fs, tmp.path().to_string_lossy().as_ref())
        .expect("resolve fs object store");
    let shard = JobStoreShard::open_with_resolved_store(
        "test".to_string(),
        &resolved.canonical_path,
        OpenShardOptions {
            store: resolved.store,
            wal_store: None,
            wal_close_config: None,
            slatedb_settings: Some(slatedb_settings),
            memory_cache: None,
            rate_limiter,
            metrics: Some(metrics.clone()),
            concurrency_reconcile_interval,
            counter_reconciliation_seconds: None,
            hydrate_all_at_startup: false,
            grant_scanner,
            concurrency_reconcile_scan_slice:
                silo::settings::DEFAULT_CONCURRENCY_RECONCILE_SCAN_SLICE,
            holder_drift_scan_slice: silo::settings::DEFAULT_HOLDER_DRIFT_SCAN_SLICE,
            orphan_holder_sweep_slice: silo::settings::DEFAULT_ORPHAN_HOLDER_SWEEP_SLICE,
            orphan_holder_grace_ms: silo::settings::DEFAULT_ORPHAN_HOLDER_GRACE_MS,
            orphan_holder_stale_ms: silo::settings::DEFAULT_ORPHAN_HOLDER_STALE_MS,
            completed_job_expire_s: None,
            terminal_job_expire_s: None,
            count_from_status_counters: true,
            floating_refresh_stale_ms: silo::settings::DEFAULT_FLOATING_REFRESH_STALE_MS,
            floating_refresh_stale_max_ms: silo::settings::DEFAULT_FLOATING_REFRESH_STALE_MAX_MS,
            broker_tombstone_revive_after_generations:
                silo::settings::DEFAULT_BROKER_TOMBSTONE_REVIVE_AFTER_GENERATIONS,
            broker_full_rescan_interval_ms: silo::settings::DEFAULT_BROKER_FULL_RESCAN_INTERVAL_MS,
            broker_keyed_read_min_lag_ms: silo::settings::DEFAULT_BROKER_KEYED_READ_MIN_LAG_MS,
            broker_keyed_read_max_keys: silo::settings::DEFAULT_BROKER_KEYED_READ_MAX_KEYS,
            lease_reaper_full_scan_interval_ms:
                silo::settings::DEFAULT_LEASE_REAPER_FULL_SCAN_INTERVAL_MS,
            enqueue_time_index_backfill: Default::default(),
            drain_rows: Default::default(),
        },
        ShardRange::full(),
    )
    .await
    .expect("open shard");
    (tmp, shard, metrics)
}

/// Open a temp shard with a specific range (useful for testing split-aware behavior)
pub async fn open_temp_shard_with_range(
    range: ShardRange,
) -> (tempfile::TempDir, std::sync::Arc<JobStoreShard>) {
    let rate_limiter = MockGubernatorClient::new_arc();
    let tmp = tempfile::tempdir().unwrap();
    let cfg = DatabaseConfig {
        name: "test".to_string(),
        backend: Backend::Fs,
        path: tmp.path().to_string_lossy().to_string(),
        slatedb: Some(fast_flush_slatedb_settings()),
        ..Default::default()
    };
    let shard = JobStoreShard::open(&cfg, rate_limiter, None, range)
        .await
        .expect("open shard");
    (tmp, shard)
}

/// Open a temp shard with a custom rate limiter (useful for testing rate limit behavior)
pub async fn open_temp_shard_with_rate_limiter(
    rate_limiter: Arc<dyn RateLimitClient>,
) -> (tempfile::TempDir, std::sync::Arc<JobStoreShard>) {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = DatabaseConfig {
        name: "test".to_string(),
        backend: Backend::Fs,
        path: tmp.path().to_string_lossy().to_string(),
        // Use fast flush interval for tests to speed them up
        slatedb: Some(fast_flush_slatedb_settings()),
        ..Default::default()
    };
    let shard = JobStoreShard::open(&cfg, rate_limiter, None, ShardRange::full())
        .await
        .expect("open shard");
    (tmp, shard)
}

/// Configuration for opening a shard with separate WAL storage
pub struct WalShardConfig {
    pub data_dir: tempfile::TempDir,
    pub wal_dir: tempfile::TempDir,
    pub apply_wal_on_close: bool,
}

/// Open a temp shard with a separate local WAL directory (for testing WAL flush behavior)
pub async fn open_temp_shard_with_local_wal(
    flush_on_close: bool,
) -> (WalShardConfig, std::sync::Arc<JobStoreShard>) {
    let rate_limiter = MockGubernatorClient::new_arc();
    open_temp_shard_with_local_wal_and_rate_limiter(rate_limiter, flush_on_close).await
}

/// Open a temp shard with separate local WAL directory and custom rate limiter
pub async fn open_temp_shard_with_local_wal_and_rate_limiter(
    rate_limiter: Arc<dyn RateLimitClient>,
    flush_on_close: bool,
) -> (WalShardConfig, std::sync::Arc<JobStoreShard>) {
    use silo::settings::WalConfig;

    let data_dir = tempfile::tempdir().unwrap();
    let wal_dir = tempfile::tempdir().unwrap();

    let cfg = DatabaseConfig {
        name: "test".to_string(),
        backend: Backend::Fs, // Main data backend - simulates object storage (could be s3 in prod)
        path: data_dir.path().to_string_lossy().to_string(),
        wal: Some(WalConfig {
            backend: Backend::Fs, // Local WAL
            path: wal_dir.path().to_string_lossy().to_string(),
        }),
        apply_wal_on_close: flush_on_close,
        slatedb: Some(fast_flush_slatedb_settings()),
        ..Default::default()
    };

    let shard = JobStoreShard::open(&cfg, rate_limiter, None, ShardRange::full())
        .await
        .expect("open shard with local WAL");

    let config = WalShardConfig {
        data_dir,
        wal_dir,
        apply_wal_on_close: flush_on_close,
    };

    (config, shard)
}

pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

pub async fn first_kv_with_prefix(
    db: &InstrumentedDb,
    prefix: &str,
) -> Option<(String, bytes::Bytes)> {
    let start: Vec<u8> = prefix.as_bytes().to_vec();
    let mut end: Vec<u8> = prefix.to_string().into_bytes();
    end.push(0xFF);
    let mut iter = db.scan::<Vec<u8>, _>(start..=end).await.ok()?;
    let first = iter.next().await.ok()?;
    first.map(|kv| (String::from_utf8_lossy(&kv.key).to_string(), kv.value))
}

/// Get first key/value with a binary prefix (for storekey-encoded keys).
pub async fn first_kv_with_binary_prefix(
    db: &InstrumentedDb,
    prefix: &[u8],
) -> Option<(Vec<u8>, bytes::Bytes)> {
    let start = prefix.to_vec();
    let end = silo::keys::end_bound(&start);
    let mut iter = db.scan::<Vec<u8>, _>(start..end).await.ok()?;
    let first = iter.next().await.ok()?;
    first.map(|kv| (kv.key.to_vec(), kv.value))
}

/// Get first task key/value (0x05 prefix).
pub async fn first_task_kv(db: &InstrumentedDb) -> Option<(Vec<u8>, bytes::Bytes)> {
    first_kv_with_binary_prefix(db, &silo::keys::tasks_prefix()).await
}

/// Get first lease key/value (0x06 prefix).
pub async fn first_lease_kv(db: &InstrumentedDb) -> Option<(Vec<u8>, bytes::Bytes)> {
    first_kv_with_binary_prefix(db, &silo::keys::leases_prefix()).await
}

/// Get first concurrency request key/value (0x08 prefix).
pub async fn first_concurrency_request_kv(db: &InstrumentedDb) -> Option<(Vec<u8>, bytes::Bytes)> {
    first_kv_with_binary_prefix(db, &silo::keys::concurrency_requests_prefix()).await
}

pub async fn count_tasks_before(db: &InstrumentedDb, cutoff_ms: i64) -> usize {
    let start: Vec<u8> = b"tasks/".to_vec();
    let mut end: Vec<u8> = b"tasks/".to_vec();
    end.push(0xFF);
    let mut iter = db.scan::<Vec<u8>, _>(start..=end).await.unwrap();
    let mut count = 0usize;
    loop {
        let maybe = iter.next().await.unwrap();
        let Some(kv) = maybe else { break };
        let key_str = String::from_utf8_lossy(&kv.key).to_string();
        if let Some(ts) = parse_time_from_task_key(&key_str) {
            if (ts as i64) < cutoff_ms {
                count += 1;
            }
        }
    }
    count
}

pub async fn count_with_prefix(db: &InstrumentedDb, prefix: &str) -> usize {
    let start: Vec<u8> = prefix.as_bytes().to_vec();
    let mut end: Vec<u8> = prefix.to_string().into_bytes();
    end.push(0xFF);
    let mut iter = db.scan::<Vec<u8>, _>(start..=end).await.unwrap();
    let mut count = 0usize;
    loop {
        let maybe = iter.next().await.unwrap();
        if maybe.is_none() {
            break;
        }
        count += 1;
    }
    count
}

/// Count keys with a binary prefix (for use with storekey-encoded keys).
pub async fn count_with_binary_prefix(db: &InstrumentedDb, prefix: &[u8]) -> usize {
    let start = prefix.to_vec();
    let end = silo::keys::end_bound(&start);
    let mut iter = db.scan::<Vec<u8>, _>(start..end).await.unwrap();
    let mut count = 0usize;
    loop {
        let maybe = iter.next().await.unwrap();
        if maybe.is_none() {
            break;
        }
        count += 1;
    }
    count
}

/// Count job info keys (0x01 prefix).
pub async fn count_job_info_keys(db: &InstrumentedDb) -> usize {
    count_with_binary_prefix(db, &silo::keys::jobs_prefix()).await
}

/// Count job info keys for a specific tenant.
pub async fn count_job_info_keys_for_tenant(db: &InstrumentedDb, tenant: &str) -> usize {
    count_with_binary_prefix(db, &silo::keys::job_info_prefix(tenant)).await
}

/// Count job status keys (0x02 prefix).
pub async fn count_job_status_keys(db: &InstrumentedDb) -> usize {
    count_with_binary_prefix(db, &[0x02]).await
}

/// Count status/time index keys (0x03 prefix).
pub async fn count_status_time_index_keys(db: &InstrumentedDb) -> usize {
    count_with_binary_prefix(db, &[0x03]).await
}

/// Count task keys (0x05 prefix).
pub async fn count_task_keys(db: &InstrumentedDb) -> usize {
    count_with_binary_prefix(db, &silo::keys::tasks_prefix()).await
}

/// Count lease keys (0x06 prefix).
pub async fn count_lease_keys(db: &InstrumentedDb) -> usize {
    count_with_binary_prefix(db, &silo::keys::leases_prefix()).await
}

/// Count concurrency request keys (0x08 prefix).
pub async fn count_concurrency_requests(db: &InstrumentedDb) -> usize {
    count_with_binary_prefix(db, &silo::keys::concurrency_requests_prefix()).await
}

/// Count concurrency holder keys (0x09 prefix).
pub async fn count_concurrency_holders(db: &InstrumentedDb) -> usize {
    count_with_binary_prefix(db, &silo::keys::concurrency_holders_prefix()).await
}

/// Count concurrency holder keys for a specific tenant.
pub async fn count_concurrency_holders_for_tenant(db: &InstrumentedDb, tenant: &str) -> usize {
    count_with_binary_prefix(db, &silo::keys::concurrency_holders_tenant_prefix(tenant)).await
}

/// Encode a JSON value as MessagePack bytes for use as a job payload.
/// This is a helper for tests to create MessagePack-encoded payloads.
pub fn msgpack_payload(value: &serde_json::Value) -> Vec<u8> {
    rmp_serde::to_vec(value).expect("failed to encode payload as messagepack")
}

/// Scan the whole task keyspace and report every `(tenant, job_id, attempt)`
/// with MORE than one live terminal task row (`RunAttempt` or
/// `CheckRateLimit`), one human-readable violation string per group.
///
/// A job's limit chain must keep at most one live terminal row per
/// `(job_id, attempt)` — the trailing `epoch_ms` in the task key is a
/// write-time disambiguator, not identity, so a second row at a different
/// epoch is a double materialization that dispatches the same attempt twice.
/// Non-terminal variants (`RequestTicket`, `RefreshFloatingLimit`) are not
/// counted: tickets park a chain rather than dispatch it, and refresh tasks
/// use synthetic per-queue job ids.
pub async fn duplicate_live_terminal_task_rows(db: &InstrumentedDb) -> Vec<String> {
    use silo::task::Task;
    use std::collections::HashMap;

    let start = silo::keys::tasks_prefix();
    let end = silo::keys::end_bound(&start);
    let mut iter = db
        .scan::<Vec<u8>, _>(start..end)
        .await
        .expect("scan task keyspace");

    let mut rows: HashMap<(String, String, u32), Vec<String>> = HashMap::new();
    loop {
        let maybe = iter.next().await.expect("iterate task keyspace");
        let Some(kv) = maybe else { break };
        let Some(parsed) = silo::keys::parse_task_key(&kv.key) else {
            continue;
        };
        let (variant, tenant) = match silo::codec::decode_task(&kv.value) {
            Ok(Task::RunAttempt { tenant, .. }) => ("RunAttempt", tenant),
            Ok(Task::CheckRateLimit { tenant, .. }) => ("CheckRateLimit", tenant),
            Ok(_) => continue,
            Err(e) => panic!(
                "undecodable task row at key {:?}: {e} -- a corrupt terminal row would \
                 silently escape the invariant check",
                parsed
            ),
        };
        rows.entry((tenant, parsed.job_id.clone(), parsed.attempt))
            .or_default()
            .push(format!(
                "{variant}@start={},epoch={}",
                parsed.start_time_ms, parsed.epoch_ms
            ));
    }

    let mut violations: Vec<String> = rows
        .into_iter()
        .filter(|(_, group)| group.len() > 1)
        .map(|((tenant, job_id, attempt), group)| {
            format!(
                "tenant={tenant} job={job_id} attempt={attempt}: {} live terminal task rows [{}]",
                group.len(),
                group.join(", ")
            )
        })
        .collect();
    violations.sort();
    violations
}

/// Assert the "at most one live terminal task row per `(job_id, attempt)`"
/// invariant across the shard's whole task keyspace.
pub async fn assert_single_live_terminal_task_row_per_attempt(db: &InstrumentedDb) {
    let violations = duplicate_live_terminal_task_rows(db).await;
    assert!(
        violations.is_empty(),
        "single-live-terminal-row invariant violated:\n  {}",
        violations.join("\n  ")
    );
}

/// Durably write a live RunAttempt lease at `task_id`'s lease key, naming
/// `worker_id` as the owner -- the state a prior dispatch of the same task id
/// leaves behind. Flushes so a subsequent dequeue's point read sees it.
#[allow(clippy::too_many_arguments)]
pub async fn write_run_attempt_lease(
    shard: &JobStoreShard,
    worker_id: &str,
    task_id: &str,
    tenant: &str,
    job_id: &str,
    task_group: &str,
    expiry_ms: i64,
    started_at_ms: i64,
) {
    let lease = silo::task::LeaseRecord {
        worker_id: worker_id.to_string(),
        task: silo::task::Task::RunAttempt {
            id: task_id.to_string(),
            tenant: tenant.to_string(),
            job_id: job_id.to_string(),
            attempt_number: 1,
            relative_attempt_number: 1,
            held_queues: vec![],
            task_group: task_group.to_string(),
        },
        expiry_ms,
        started_at_ms,
    };
    let mut batch = slatedb::WriteBatch::new();
    batch.put(
        &silo::keys::leased_task_key(task_id),
        &silo::codec::encode_lease(&lease),
    );
    shard.db().write(batch).await.expect("write lease");
    shard.db().flush().await.expect("flush lease");
}

/// Poll an async function until the predicate returns true, or timeout.
/// Returns the last value produced by `f`.
pub async fn poll_until<F, Fut, T, P>(mut f: F, predicate: P, timeout_ms: u64) -> T
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = T>,
    P: Fn(&T) -> bool,
{
    let start = std::time::Instant::now();
    loop {
        let value = f().await;
        if predicate(&value) {
            return value;
        }
        if start.elapsed() > Duration::from_millis(timeout_ms) {
            return value;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Dequeue from `task_group` until `n` tasks have been leased, returning them
/// in the order they were leased. The broker buffer is filled asynchronously
/// by a background DB scan, so a single `dequeue` call can return a partial or
/// empty batch under CPU load; this accumulates across calls, bounded by a
/// deadline so a real task loss fails loudly instead of hanging.
///
/// A scan buffers the rows committed before it began, so the tasks come back
/// in task key order only when the jobs were enqueued in that order: a job
/// enqueued after others it sorts ahead of can be leased behind them.
pub async fn dequeue_tasks_until(
    shard: &JobStoreShard,
    worker: &str,
    task_group: &str,
    n: usize,
) -> Vec<silo::task::LeasedTask> {
    let mut tasks = Vec::with_capacity(n);
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while tasks.len() < n {
        let batch = shard
            .dequeue(worker, task_group, n - tasks.len())
            .await
            .expect("dequeue")
            .tasks;
        tasks.extend(batch);
        if tasks.len() < n {
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for {n} ready tasks; got {}",
                tasks.len()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    tasks
}

/// [`dequeue_tasks_until`], returning the leased tasks' task_ids.
pub async fn dequeue_task_ids_until(
    shard: &JobStoreShard,
    worker: &str,
    task_group: &str,
    n: usize,
) -> Vec<String> {
    dequeue_tasks_until(shard, worker, task_group, n)
        .await
        .iter()
        .map(|t| t.attempt().task_id().to_string())
        .collect()
}

/// Render the Prometheus registry as text exposition format.
pub fn gather_metrics_text(metrics: &silo::metrics::Metrics) -> String {
    use prometheus::{Encoder, TextEncoder};
    let encoder = TextEncoder::new();
    let metric_families = metrics.registry().gather();
    let mut buffer = Vec::new();
    encoder.encode(&metric_families, &mut buffer).unwrap();
    String::from_utf8(buffer).unwrap()
}

/// Value of the first metric line matching all substrings; panics when no
/// line matches. Use `metric_value_or_zero` for counters that may never fire.
pub fn extract_metric_value(body: &str, substrings: &[&str]) -> f64 {
    let line = body
        .lines()
        .find(|l| !l.starts_with('#') && substrings.iter().all(|s| l.contains(s)))
        .unwrap_or_else(|| panic!("metric line not found for substrings {:?}", substrings));
    line.rsplit_once(' ')
        .unwrap_or_else(|| panic!("no space-separated value in line: {}", line))
        .1
        .parse::<f64>()
        .unwrap_or_else(|_| panic!("could not parse metric value from line: {}", line))
}

/// Value of the first metric line matching all substrings, or 0.0 when no
/// line matches (a counter that never fired is absent from the scrape).
pub fn metric_value_or_zero(body: &str, substrings: &[&str]) -> f64 {
    body.lines()
        .find(|l| !l.starts_with('#') && substrings.iter().all(|s| l.contains(s)))
        .and_then(|line| line.rsplit_once(' '))
        .and_then(|(_, v)| v.parse::<f64>().ok())
        .unwrap_or(0.0)
}

/// Open a temp shard wired to a fresh Metrics registry, applying `overrides`
/// to the `DatabaseConfig` before opening.
pub async fn open_temp_shard_with_metrics_and_config(
    overrides: impl FnOnce(&mut DatabaseConfig),
) -> (
    tempfile::TempDir,
    std::sync::Arc<JobStoreShard>,
    silo::metrics::Metrics,
) {
    let rate_limiter = MockGubernatorClient::new_arc();
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = DatabaseConfig {
        name: "test".to_string(),
        backend: Backend::Fs,
        path: tmp.path().to_string_lossy().to_string(),
        slatedb: Some(fast_flush_slatedb_settings()),
        ..Default::default()
    };
    overrides(&mut cfg);
    let metrics = silo::metrics::init().expect("init metrics");
    let shard = JobStoreShard::open(
        &cfg,
        rate_limiter,
        Some(metrics.clone()),
        ShardRange::full(),
    )
    .await
    .expect("open shard");
    (tmp, shard, metrics)
}

/// Open a temp shard with a custom `floating_refresh_stale_ms` threshold, for
/// tests that age out an outstanding floating limit refresh flag.
pub async fn open_temp_shard_with_floating_refresh_stale_ms(
    stale_ms: u64,
) -> (
    tempfile::TempDir,
    std::sync::Arc<JobStoreShard>,
    silo::metrics::Metrics,
) {
    open_temp_shard_with_metrics_and_config(|cfg| cfg.floating_refresh_stale_ms = stale_ms).await
}

/// Open a temp shard with a custom base stale window and cap, for tests
/// that back consecutive stale resets off.
pub async fn open_temp_shard_with_floating_refresh_stale_window(
    stale_ms: u64,
    stale_max_ms: u64,
) -> (
    tempfile::TempDir,
    std::sync::Arc<JobStoreShard>,
    silo::metrics::Metrics,
) {
    open_temp_shard_with_metrics_and_config(|cfg| {
        cfg.floating_refresh_stale_ms = stale_ms;
        cfg.floating_refresh_stale_max_ms = stale_max_ms;
    })
    .await
}

/// Open a temp shard with a custom `broker_tombstone_revive_after_generations`
/// bound, for tests that revive a task row the broker is still suppressing
/// behind an ack tombstone.
pub async fn open_temp_shard_with_tombstone_revive_after_generations(
    revive_after: u64,
) -> (
    tempfile::TempDir,
    std::sync::Arc<JobStoreShard>,
    silo::metrics::Metrics,
) {
    open_temp_shard_with_metrics_and_config(|cfg| {
        cfg.broker_tombstone_revive_after_generations = revive_after
    })
    .await
}

/// Dequeue from `task_group` until `n` RefreshFloatingLimit tasks have been
/// leased, or `timeout` elapses. Each dequeue against an empty buffer wakes
/// the broker scanner, so this also advances scan generations. Run tasks
/// leased along the way are returned too so callers can settle them.
pub async fn dequeue_refresh_tasks_until(
    shard: &JobStoreShard,
    worker: &str,
    task_group: &str,
    n: usize,
    timeout: Duration,
) -> silo::job_store_shard::DequeueResult {
    let mut merged = silo::job_store_shard::DequeueResult {
        tasks: Vec::new(),
        refresh_tasks: Vec::new(),
    };
    let deadline = std::time::Instant::now() + timeout;
    while merged.refresh_tasks.len() < n {
        let batch = shard
            .dequeue(worker, task_group, 10)
            .await
            .expect("dequeue");
        merged.tasks.extend(batch.tasks);
        merged.refresh_tasks.extend(batch.refresh_tasks);
        if merged.refresh_tasks.len() < n {
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for {n} refresh tasks in {task_group}; got {}",
                merged.refresh_tasks.len()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    merged
}

/// Make a directory tree read-only so SlateDB writes fail, simulating a storage failure.
pub fn make_dir_tree_readonly(path: &std::path::Path) {
    use std::os::unix::fs::PermissionsExt;
    if let Ok(entries) = std::fs::read_dir(path) {
        for entry in entries.flatten() {
            let entry_path = entry.path();
            if entry_path.is_dir() {
                make_dir_tree_readonly(&entry_path);
            } else {
                let _ =
                    std::fs::set_permissions(&entry_path, std::fs::Permissions::from_mode(0o444));
            }
        }
    }
    // Keep execute so the tree stays traversable.
    let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o555));
}

/// Restore a directory tree made read-only by [`make_dir_tree_readonly`].
pub fn restore_dir_tree_writable(path: &std::path::Path) {
    use std::os::unix::fs::PermissionsExt;
    // Restore the directory before reading it so its entries are reachable.
    let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755));
    if let Ok(entries) = std::fs::read_dir(path) {
        for entry in entries.flatten() {
            let entry_path = entry.path();
            if entry_path.is_dir() {
                restore_dir_tree_writable(&entry_path);
            } else {
                let _ =
                    std::fs::set_permissions(&entry_path, std::fs::Permissions::from_mode(0o644));
            }
        }
    }
}

/// One decoded moved-start list entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MovedStartEntry {
    pub priority: u8,
    pub enqueue_time_ms: i64,
    pub job_id: String,
    pub next_attempt_starts_after_ms: Option<i64>,
}

/// A tenant's moved-start list in key order.
pub async fn moved_start_entries(db: &InstrumentedDb, tenant: &str) -> Vec<MovedStartEntry> {
    use silo::keys::{
        StatusEnqueueTimeIndexValue, end_bound, idx_moved_start_tenant_prefix,
        parse_moved_start_key,
    };
    let start = idx_moved_start_tenant_prefix(tenant);
    let end = end_bound(&start);
    let mut iter = db.scan::<Vec<u8>, _>(start..end).await.expect("scan");
    let mut out = Vec::new();
    while let Some(kv) = iter.next().await.expect("next") {
        let key = parse_moved_start_key(&kv.key).expect("moved-start key");
        let value = StatusEnqueueTimeIndexValue::decode(&kv.value).expect("moved-start value");
        out.push(MovedStartEntry {
            priority: key.priority,
            enqueue_time_ms: key.enqueue_time_ms(),
            job_id: key.job_id,
            next_attempt_starts_after_ms: value.next_attempt_starts_after_ms,
        });
    }
    out
}

/// Check a tenant's moved-start list against every job's stored status, and
/// return the list.
///
/// - Every entry is for a job whose status is a moved-start candidate, at
///   the job's priority and enqueue time, carrying the status's next-attempt
///   time.
/// - Every job whose status is listed as of now has an entry. A status
///   listed now was listed when it was written, since the clock has only
///   moved forward since.
pub async fn assert_moved_start_list_consistent(
    shard: &JobStoreShard,
    tenant: &str,
) -> Vec<MovedStartEntry> {
    use silo::keys::{
        end_bound, job_info_prefix, moved_start_candidate, moved_start_listed, parse_job_info_key,
    };
    let now = now_ms();
    let entries = moved_start_entries(shard.db(), tenant).await;

    let start = job_info_prefix(tenant);
    let end = end_bound(&start);
    let mut iter = shard
        .db()
        .scan::<Vec<u8>, _>(start..end)
        .await
        .expect("scan jobs");
    let mut jobs = std::collections::HashMap::new();
    while let Some(kv) = iter.next().await.expect("next job") {
        let id = parse_job_info_key(&kv.key).expect("job key").job_id;
        let view = shard
            .get_job(tenant, &id)
            .await
            .expect("get_job")
            .expect("job exists");
        let status = shard.get_job_status(tenant, &id).await.expect("status");
        jobs.insert(id, (view.enqueue_time_ms(), view.priority(), status));
    }

    for entry in &entries {
        let Some((enqueue_time_ms, priority, status)) = jobs.get(&entry.job_id) else {
            panic!("moved-start entry for a missing job: {entry:?}");
        };
        let status = status
            .as_ref()
            .unwrap_or_else(|| panic!("moved-start entry for a job without a status: {entry:?}"));
        assert!(
            moved_start_candidate(status, *enqueue_time_ms),
            "moved-start entry for a job that cannot be listed: {entry:?} {status:?}"
        );
        assert_eq!(
            (entry.enqueue_time_ms, entry.priority),
            (*enqueue_time_ms, *priority),
            "moved-start entry fields: {entry:?}"
        );
        assert_eq!(
            entry.next_attempt_starts_after_ms, status.next_attempt_starts_after_ms,
            "moved-start entry value: {entry:?} {status:?}"
        );
    }
    for (id, (enqueue_time_ms, _, status)) in &jobs {
        let Some(status) = status else { continue };
        if moved_start_listed(status, *enqueue_time_ms, now) {
            assert!(
                entries.iter().any(|e| &e.job_id == id),
                "{id} is listed as of now but has no moved-start entry: {status:?} enqueued at {enqueue_time_ms}"
            );
        }
    }
    entries
}
