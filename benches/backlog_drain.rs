//! SST blocks and indexes read per dequeued job while draining a deep
//! single-tenant backlog behind a concurrency limit.
//!
//! The fixture is one tenant with `BACKLOG_JOBS` jobs enqueued at a steady
//! rate behind one concurrency queue, compacted into sorted runs and closed.
//! Each measured run copies the fixture, reopens it with an empty cache and
//! drains `BACKLOG_DRAIN_JOBS` jobs through dequeue and
//! `report_attempt_outcome`, with the grant scanner running. The run reports
//! SlateDB's cache counters and object-store reads over the drain, divided
//! by the number of jobs dequeued.
//!
//! Two job id shapes are measured:
//! - `random`: `shopify-webhook-<random>`, unrelated to enqueue order.
//! - `ordered`: `shopify-webhook-<sequence>`, sorted in enqueue order. This
//!   is the control: the same rows and the same reads, with keys that sort in
//!   the order the drain visits them.
//!
//! Three drain row states are measured for the `random` shape (see
//! `silo::drain_rows`):
//! - `off`: no drain rows; every read on the drain path is by job id.
//! - `native`: the backlog was enqueued by an owner that writes drain rows.
//! - `backfilled`: the backlog was enqueued by an owner that wrote no drain
//!   rows and recorded no enqueue time on its request and task rows, then
//!   swept and compacted. The sweep writes rows in job id order, so they are
//!   spread across the runs it flushed until a compaction merges them.
//!
//! The caches are a small fraction of the dataset, as they are on a deep
//! production shard, so a block read once is usually evicted before it is
//! read again. Distinct object-store ranges read over the drain are counted
//! separately: that number does not depend on the cache sizes.
//!
//! A shard reads every pending job's `JOB_INFO` once after it opens, to
//! rebuild its queue gauges. Each run waits for that to finish before it
//! starts counting.
//!
//! Environment:
//! - `BACKLOG_JOBS` (default 200000)
//! - `BACKLOG_DRAIN_JOBS` (default 20000)
//! - `BACKLOG_PAYLOAD_BYTES` (default 1024)
//! - `BACKLOG_CONCURRENCY` (default 50)
//! - `BACKLOG_ENQUEUE_SPACING_MS` (default 7)
//! - `BACKLOG_ID_SHAPES` (default `random,ordered`)
//! - `BACKLOG_DRAIN_ROWS` (default `off,native,backfilled`)
//! - `BACKLOG_BLOCK_CACHE_BYTES` (default 1048576)
//! - `BACKLOG_META_CACHE_BYTES` (default 2097152)
//! - `BACKLOG_REBUILD=1` rebuilds a cached fixture.

use async_trait::async_trait;
use futures::StreamExt;
use futures::stream::BoxStream;
use silo::gubernator::NullGubernatorClient;
use silo::job::{ConcurrencyLimit, Limit};
use silo::job_attempt::AttemptOutcome;
use silo::job_store_shard::{JobStoreShard, OpenShardOptions};
use silo::settings::DrainRowsConfig;
use silo::shard_range::ShardRange;
use slatedb::object_store::path::Path as ObjPath;
use slatedb::object_store::{
    GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as ObjectStoreResult,
};
use slatedb_common::metrics::MetricValue;
use std::collections::HashSet;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const ROOT: &str = "./tmp/backlog-drain-bench";
const TENANT: &str = "env-backlog";
const TASK_GROUP: &str = "backlog-drain";
const QUEUE: &str = "env-backlog-queue";
const DRAIN_WORKERS: usize = 8;
const DEQUEUE_BATCH: usize = 8;
const ENQUEUE_IN_FLIGHT: usize = 256;
/// Compacted SST size for the fixture. Production sorted runs hold hundreds
/// of 256 MiB SSTs; a small SST size gives the fixture a comparable number
/// of SSTs, so index loads are spread the same way.
const FIXTURE_MAX_SST_BYTES: usize = 4 * 1024 * 1024;

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum IdShape {
    Random,
    Ordered,
}

impl IdShape {
    fn parse(s: &str) -> Option<Self> {
        match s.trim() {
            "random" => Some(Self::Random),
            "ordered" => Some(Self::Ordered),
            _ => None,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Random => "random",
            Self::Ordered => "ordered",
        }
    }

    fn job_id(self, index: usize) -> String {
        match self {
            Self::Random => format!("shopify-webhook-{}", splitmix64(index as u64)),
            Self::Ordered => format!("shopify-webhook-{:020}", index),
        }
    }
}

fn splitmix64(index: u64) -> u64 {
    let mut z = index.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Incompressible-looking payload, distinct per job.
fn payload(index: usize, len: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(len);
    let mut state = splitmix64(index as u64 ^ 0xA5A5_A5A5);
    while out.len() < len {
        state = splitmix64(state);
        out.extend_from_slice(&state.to_le_bytes());
    }
    out.truncate(len);
    out
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

// ---------------------------------------------------------------------------
// Object store that counts reads
// ---------------------------------------------------------------------------

#[derive(Debug, Default)]
struct ReadCounts {
    requests: AtomicU64,
    bytes: AtomicU64,
    /// Distinct (object, range start) pairs read since the last reset.
    distinct: Mutex<HashSet<(String, u64)>>,
}

impl ReadCounts {
    fn record(&self, location: &ObjPath, start: u64, len: u64) {
        self.requests.fetch_add(1, Ordering::Relaxed);
        self.bytes.fetch_add(len, Ordering::Relaxed);
        self.distinct
            .lock()
            .unwrap()
            .insert((location.as_ref().to_string(), start));
    }

    fn reset_distinct(&self) {
        self.distinct.lock().unwrap().clear();
    }

    fn distinct_len(&self) -> u64 {
        self.distinct.lock().unwrap().len() as u64
    }
}

#[derive(Debug)]
struct CountingStore {
    inner: Arc<dyn ObjectStore>,
    counts: Arc<ReadCounts>,
}

impl std::fmt::Display for CountingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CountingStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for CountingStore {
    async fn put_opts(
        &self,
        location: &ObjPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> ObjectStoreResult<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjPath,
        opts: PutMultipartOptions,
    ) -> ObjectStoreResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjPath,
        options: GetOptions,
    ) -> ObjectStoreResult<GetResult> {
        let result = self.inner.get_opts(location, options).await?;
        if !location.as_ref().contains("/wal/") {
            self.counts.record(
                location,
                result.range.start,
                result.range.end - result.range.start,
            );
        }
        Ok(result)
    }

    async fn get_ranges(
        &self,
        location: &ObjPath,
        ranges: &[Range<u64>],
    ) -> ObjectStoreResult<Vec<bytes::Bytes>> {
        let result = self.inner.get_ranges(location, ranges).await?;
        if !location.as_ref().contains("/wal/") {
            for (range, bytes) in ranges.iter().zip(result.iter()) {
                self.counts
                    .record(location, range.start, bytes.len() as u64);
            }
        }
        Ok(result)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, ObjectStoreResult<ObjPath>>,
    ) -> BoxStream<'static, ObjectStoreResult<ObjPath>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&ObjPath>) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&ObjPath>) -> ObjectStoreResult<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjPath,
        to: &ObjPath,
        options: slatedb::object_store::CopyOptions,
    ) -> ObjectStoreResult<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

// ---------------------------------------------------------------------------
// Shard
// ---------------------------------------------------------------------------

/// How the measured shard came by its drain rows.
#[derive(Clone, Copy, PartialEq, Eq)]
enum DrainRows {
    Off,
    Native,
    Backfilled,
}

impl DrainRows {
    fn parse(s: &str) -> Option<Self> {
        match s.trim() {
            "off" => Some(Self::Off),
            "native" => Some(Self::Native),
            "backfilled" => Some(Self::Backfilled),
            _ => None,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Native => "native",
            Self::Backfilled => "backfilled",
        }
    }

    /// The setting the measured shard runs with.
    fn config(self) -> DrainRowsConfig {
        DrainRowsConfig {
            read: self != Self::Off,
            // The bench waits for the sweep, so it runs unpaced.
            pause_ms: 0,
            ..Default::default()
        }
    }
}

#[derive(Clone, Copy)]
enum Phase {
    /// Building the fixture: small memtables and SSTs, default caches.
    Build,
    /// Measuring: default memtable size, the given cache sizes.
    Measure {
        block_cache_bytes: u64,
        meta_cache_bytes: u64,
    },
}

async fn open_shard(
    dir: &str,
    store: Arc<dyn ObjectStore>,
    phase: Phase,
    drain_rows: DrainRowsConfig,
) -> Arc<JobStoreShard> {
    let mut settings = slatedb::config::Settings {
        flush_interval: Some(Duration::from_millis(2)),
        ..Default::default()
    };
    if let Some(compactor) = settings.compactor_options.as_mut() {
        compactor.max_sst_size = FIXTURE_MAX_SST_BYTES;
        compactor.poll_interval = Duration::from_millis(200);
    }
    let memory_cache = match phase {
        Phase::Build => {
            settings.l0_sst_size_bytes = FIXTURE_MAX_SST_BYTES;
            None
        }
        Phase::Measure {
            block_cache_bytes,
            meta_cache_bytes,
        } => Some(silo::settings::MemoryCacheConfig {
            block_cache_bytes: Some(block_cache_bytes),
            meta_cache_bytes: Some(meta_cache_bytes),
        }),
    };
    JobStoreShard::open_with_resolved_store(
        "backlog-drain-bench".to_string(),
        dir,
        OpenShardOptions {
            store,
            wal_store: None,
            wal_close_config: None,
            slatedb_settings: Some(settings),
            memory_cache,
            rate_limiter: NullGubernatorClient::new(),
            metrics: None,
            concurrency_reconcile_interval: Duration::from_secs(5),
            counter_reconciliation_seconds: None,
            hydrate_all_at_startup: false,
            // Production retention: a terminal job's rows are rewritten with
            // a TTL when its last attempt is reported.
            completed_job_expire_s: Some(86_400),
            terminal_job_expire_s: Some(604_800),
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
            drain_rows,
            grant_scanner: silo::concurrency::GrantScannerConfig::default(),
            concurrency_reconcile_scan_slice:
                silo::settings::DEFAULT_CONCURRENCY_RECONCILE_SCAN_SLICE,
            holder_drift_scan_slice: silo::settings::DEFAULT_HOLDER_DRIFT_SCAN_SLICE,
            orphan_holder_sweep_slice: silo::settings::DEFAULT_ORPHAN_HOLDER_SWEEP_SLICE,
            orphan_holder_grace_ms: silo::settings::DEFAULT_ORPHAN_HOLDER_GRACE_MS,
            orphan_holder_stale_ms: silo::settings::DEFAULT_ORPHAN_HOLDER_STALE_MS,
        },
        ShardRange::full(),
    )
    .await
    .expect("open bench shard")
}

fn local_store(root: &Path) -> Arc<dyn ObjectStore> {
    let canonical = root.canonicalize().expect("canonicalize bench root");
    Arc::new(
        slatedb::object_store::local::LocalFileSystem::new_with_prefix(&canonical)
            .expect("create LocalFileSystem"),
    )
}

// ---------------------------------------------------------------------------
// Fixture
// ---------------------------------------------------------------------------

struct Params {
    jobs: usize,
    drain_jobs: usize,
    payload_bytes: usize,
    concurrency: usize,
    spacing_ms: usize,
}

impl Params {
    fn fixture_stamp(&self, drain_rows: DrainRows) -> String {
        format!(
            "jobs={} payload={} concurrency={} spacing={} sst={} recipe={}",
            self.jobs,
            self.payload_bytes,
            self.concurrency,
            self.spacing_ms,
            FIXTURE_MAX_SST_BYTES,
            match drain_rows {
                DrainRows::Off | DrainRows::Native => "enqueue",
                DrainRows::Backfilled => "enqueue,strip-enqueue-times,sweep",
            },
        )
    }
}

fn fixture_dir(shape: IdShape, drain_rows: DrainRows) -> String {
    format!("{}-fixture-{}", shape.name(), drain_rows.name())
}

/// Compactions the shard's compactor is running now.
fn running_compactions(shard: &JobStoreShard) -> i64 {
    shard
        .slatedb_metrics_recorder()
        .snapshot()
        .by_name(slatedb::compactor::stats::RUNNING_COMPACTIONS)
        .first()
        .map(|metric| match &metric.value {
            MetricValue::UpDownCounter(v) => *v,
            MetricValue::Gauge(v) => *v,
            _ => 0,
        })
        .unwrap_or(0)
}

/// Wait until the compactor is idle and the LSM shape has stopped changing.
async fn wait_for_compaction(shard: &JobStoreShard, label: &str) {
    let mut last = (usize::MAX, usize::MAX, u64::MAX);
    let mut stable_since = Instant::now();
    let deadline = Instant::now() + Duration::from_secs(1200);
    loop {
        let lsm = shard.read_lsm_state().await.expect("read lsm state");
        let shape = (
            lsm.l0_ssts.len(),
            lsm.sorted_runs.len(),
            lsm.total_sorted_run_size,
        );
        if shape != last || running_compactions(shard) > 0 {
            last = shape;
            stable_since = Instant::now();
        }
        if stable_since.elapsed() > Duration::from_secs(5) || Instant::now() > deadline {
            println!(
                "  {label}: l0_ssts={} ({} MiB) sorted_runs={} ssts={} ({} MiB)",
                lsm.l0_ssts.len(),
                lsm.total_l0_size / (1024 * 1024),
                lsm.sorted_runs.len(),
                lsm.sorted_runs.iter().map(|r| r.sst_count).sum::<usize>(),
                lsm.total_sorted_run_size / (1024 * 1024),
            );
            return;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Flush the memtable and compact the shard down: every sorted run below
/// the newest is merged into the base run, as the periodic full compaction
/// does in production.
async fn settle_lsm(shard: &JobStoreShard) {
    shard.db().flush().await.expect("flush fixture");
    wait_for_compaction(shard, "after flush").await;
    shard
        .submit_full_compaction()
        .await
        .expect("submit full compaction");
    wait_for_compaction(shard, "after full compaction").await;
}

/// Whether the fixture at `dir` was built with these parameters. Clears a
/// stale one. `BACKLOG_REBUILD` rebuilds each fixture once per run.
fn fixture_is_current(
    root: &Path,
    dir: &str,
    drain_rows: DrainRows,
    params: &Params,
    built: &HashSet<String>,
) -> bool {
    let path = root.join(dir);
    let stamp_path = root.join(format!("{dir}.stamp"));
    let rebuild = std::env::var("BACKLOG_REBUILD").is_ok() && !built.contains(dir);
    if !rebuild
        && path.exists()
        && std::fs::read_to_string(&stamp_path).ok().as_deref()
            == Some(&params.fixture_stamp(drain_rows))
    {
        println!("fixture {dir}: reusing {}", path.display());
        return true;
    }
    let _ = std::fs::remove_dir_all(&path);
    let _ = std::fs::remove_file(&stamp_path);
    false
}

fn stamp_fixture(
    root: &Path,
    dir: &str,
    drain_rows: DrainRows,
    params: &Params,
    built: &mut HashSet<String>,
) {
    std::fs::write(
        root.join(format!("{dir}.stamp")),
        params.fixture_stamp(drain_rows),
    )
    .expect("write fixture stamp");
    built.insert(dir.to_string());
}

/// Rewrite every concurrency request and task row without its job's enqueue
/// time: the rows an owner that does not record it writes.
async fn strip_recorded_enqueue_times(shard: &JobStoreShard) {
    let db = shard.db();
    let mut rewritten = Vec::new();
    let requests = silo::keys::concurrency_requests_prefix();
    let mut iter = db
        .scan::<Vec<u8>, _>(requests.clone()..silo::keys::end_bound(&requests))
        .await
        .expect("scan requests");
    while let Some(kv) = iter.next().await.expect("scan requests") {
        let tenant = silo::keys::parse_concurrency_request_key(&kv.key)
            .expect("request key")
            .tenant;
        let decoded = silo::codec::decode_concurrency_action(kv.value).expect("decode request");
        let et = decoded
            .fb()
            .variant_as_enqueue_task()
            .expect("enqueue task request");
        let job_id = et.job_id().unwrap_or_default().to_string();
        let info = db
            .get(silo::keys::job_info_key(&tenant, &job_id))
            .await
            .expect("get job info")
            .expect("job info exists");
        let action = silo::task::ConcurrencyAction::EnqueueTask {
            start_time_ms: et.start_time_ms(),
            priority: et.priority(),
            job_id,
            attempt_number: et.attempt_number(),
            relative_attempt_number: et.relative_attempt_number(),
            task_group: et.task_group().unwrap_or_default().to_string(),
            limit_index: et.limit_index(),
            held_queues: et
                .held_queues()
                .map(|queues| queues.iter().map(str::to_string).collect())
                .unwrap_or_default(),
            task_id: et.task_id().unwrap_or_default().to_string(),
            limits: silo::job::JobView::new(info)
                .expect("decode job info")
                .limits(),
        };
        rewritten.push((
            kv.key.to_vec(),
            silo::codec::encode_concurrency_action(&action),
        ));
    }
    let tasks = silo::keys::tasks_prefix();
    let mut iter = db
        .scan::<Vec<u8>, _>(tasks.clone()..silo::keys::end_bound(&tasks))
        .await
        .expect("scan tasks");
    while let Some(kv) = iter.next().await.expect("scan tasks") {
        let task = silo::codec::decode_task_validated(kv.value)
            .expect("decode task")
            .to_task()
            .expect("owned task");
        rewritten.push((kv.key.to_vec(), silo::codec::encode_task(&task)));
    }
    for chunk in rewritten.chunks(1000) {
        let mut batch = slatedb::WriteBatch::new();
        for (key, value) in chunk {
            batch.put(key, value);
        }
        db.write(batch).await.expect("rewrite rows");
    }
}

/// Build the backlog. `Backfilled` starts from a copy of the `Off` fixture,
/// strips the enqueue times its rows record, and sweeps it; the other two
/// enqueue the backlog with or without drain rows.
async fn build_fixture(
    root: &Path,
    shape: IdShape,
    drain_rows: DrainRows,
    params: &Params,
    built: &mut HashSet<String>,
) {
    let dir = fixture_dir(shape, drain_rows);
    if fixture_is_current(root, &dir, drain_rows, params, built) {
        return;
    }
    let path = root.join(&dir);
    if drain_rows == DrainRows::Backfilled {
        Box::pin(build_fixture(root, shape, DrainRows::Off, params, built)).await;
        println!("fixture {dir}: sweeping drain rows");
        copy_dir(&root.join(fixture_dir(shape, DrainRows::Off)), &path);
        let shard = open_shard(
            &dir,
            local_store(root),
            Phase::Build,
            DrainRows::Off.config(),
        )
        .await;
        shard.stop_grant_scanner();
        strip_recorded_enqueue_times(&shard).await;
        shard.close().await.expect("close fixture shard");

        let started = Instant::now();
        let shard = open_shard(&dir, local_store(root), Phase::Build, drain_rows.config()).await;
        shard.stop_grant_scanner();
        while !shard.drain_rows_readable() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        println!("  swept in {:.1?}", started.elapsed());
        settle_lsm(&shard).await;
        shard.close().await.expect("close fixture shard");
        stamp_fixture(root, &dir, drain_rows, params, built);
        return;
    }
    std::fs::create_dir_all(&path).expect("create fixture dir");

    println!("fixture {dir}: enqueueing {} jobs", params.jobs);
    let started = Instant::now();
    let shard = open_shard(&dir, local_store(root), Phase::Build, drain_rows.config()).await;
    if drain_rows == DrainRows::Native {
        // An empty shard's sweep finds nothing; once it has run, the shard
        // reads drain rows and the enqueues below write them.
        while !shard.drain_rows_readable() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    // The backlog stays parked while it is built.
    shard.stop_grant_scanner();

    let base_ms = now_ms() - (params.jobs * params.spacing_ms) as i64 - 60_000;
    let limits = vec![Limit::Concurrency(ConcurrencyLimit {
        key: QUEUE.to_string(),
        max_concurrency: params.concurrency as u32,
    })];
    futures::stream::iter(0..params.jobs)
        .map(|i| {
            let shard = Arc::clone(&shard);
            let limits = limits.clone();
            let payload = payload(i, params.payload_bytes);
            let start_at_ms = base_ms + (i * params.spacing_ms) as i64;
            async move {
                shard
                    .enqueue(
                        TENANT,
                        Some(shape.job_id(i)),
                        50,
                        start_at_ms,
                        None,
                        payload,
                        limits,
                        None,
                        TASK_GROUP,
                    )
                    .await
                    .expect("enqueue backlog job");
            }
        })
        .buffered(ENQUEUE_IN_FLIGHT)
        .collect::<Vec<()>>()
        .await;
    println!("  enqueued in {:.1?}", started.elapsed());

    settle_lsm(&shard).await;
    shard.close().await.expect("close fixture shard");
    stamp_fixture(root, &dir, drain_rows, params, built);
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).expect("create run dir");
    for entry in std::fs::read_dir(from).expect("read fixture dir") {
        let entry = entry.expect("fixture dir entry");
        let target = to.join(entry.file_name());
        if entry.file_type().expect("fixture entry type").is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), &target).expect("copy fixture file");
        }
    }
}

// ---------------------------------------------------------------------------
// Measurement
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Default)]
struct Counters {
    data_block_hit: u64,
    data_block_miss: u64,
    index_hit: u64,
    index_miss: u64,
    filter_hit: u64,
    filter_miss: u64,
    gets: u64,
    scans: u64,
    store_requests: u64,
    store_bytes: u64,
    store_distinct: u64,
}

impl Counters {
    fn read(shard: &JobStoreShard, store: &ReadCounts) -> Self {
        let snapshot = shard.slatedb_metrics_recorder().snapshot();
        let labeled = |name: &str, labels: &[(&str, &str)]| -> u64 {
            snapshot
                .by_name_and_labels(name, labels)
                .map(|metric| match &metric.value {
                    MetricValue::Counter(v) => *v,
                    _ => 0,
                })
                .unwrap_or(0)
        };
        let cache = |kind: &str, result: &str| {
            labeled(
                slatedb::db_cache_stats::ACCESS_COUNT,
                &[("entry_kind", kind), ("result", result)],
            )
        };
        Self {
            data_block_hit: cache("data_block", "hit"),
            data_block_miss: cache("data_block", "miss"),
            index_hit: cache("index", "hit"),
            index_miss: cache("index", "miss"),
            filter_hit: cache("filter", "hit"),
            filter_miss: cache("filter", "miss"),
            gets: labeled(slatedb::db_stats::REQUEST_COUNT, &[("op", "get")]),
            scans: labeled(slatedb::db_stats::REQUEST_COUNT, &[("op", "scan")]),
            store_requests: store.requests.load(Ordering::Relaxed),
            store_bytes: store.bytes.load(Ordering::Relaxed),
            store_distinct: store.distinct_len(),
        }
    }

    fn since(self, earlier: Self) -> Self {
        Self {
            data_block_hit: self.data_block_hit - earlier.data_block_hit,
            data_block_miss: self.data_block_miss - earlier.data_block_miss,
            index_hit: self.index_hit - earlier.index_hit,
            index_miss: self.index_miss - earlier.index_miss,
            filter_hit: self.filter_hit - earlier.filter_hit,
            filter_miss: self.filter_miss - earlier.filter_miss,
            gets: self.gets - earlier.gets,
            scans: self.scans - earlier.scans,
            store_requests: self.store_requests - earlier.store_requests,
            store_bytes: self.store_bytes - earlier.store_bytes,
            store_distinct: self.store_distinct,
        }
    }
}

/// Wait until the shard's open-time reads have stopped: no point read for
/// two seconds.
async fn wait_for_quiet(shard: &JobStoreShard, store: &ReadCounts) {
    let mut last = u64::MAX;
    let mut quiet_since = Instant::now();
    loop {
        let gets = Counters::read(shard, store).gets;
        if gets != last {
            last = gets;
            quiet_since = Instant::now();
        }
        if quiet_since.elapsed() > Duration::from_secs(2) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

struct RunResult {
    shape: IdShape,
    drain_rows: DrainRows,
    drained: usize,
    elapsed: Duration,
    counters: Counters,
}

async fn measure(
    root: &Path,
    shape: IdShape,
    drain_rows: DrainRows,
    block_cache_bytes: u64,
    meta_cache_bytes: u64,
    params: &Params,
) -> RunResult {
    let run_dir = format!("{}-run-{}", shape.name(), drain_rows.name());
    let run_path = root.join(&run_dir);
    let _ = std::fs::remove_dir_all(&run_path);
    copy_dir(&root.join(fixture_dir(shape, drain_rows)), &run_path);

    let counts = Arc::new(ReadCounts::default());
    let store: Arc<dyn ObjectStore> = Arc::new(CountingStore {
        inner: local_store(root),
        counts: Arc::clone(&counts),
    });
    let shard = open_shard(
        &run_dir,
        store,
        Phase::Measure {
            block_cache_bytes,
            meta_cache_bytes,
        },
        drain_rows.config(),
    )
    .await;
    assert_eq!(
        shard.drain_rows_readable(),
        drain_rows != DrainRows::Off,
        "fixture's drain row state"
    );

    // Nothing is granted during the wait: the queue's holders are all held
    // by tasks no worker has dequeued yet.
    wait_for_quiet(&shard, &counts).await;
    counts.reset_distinct();
    let before = Counters::read(&shard, &counts);
    let started = Instant::now();
    let drained = Arc::new(AtomicUsize::new(0));
    let deadline = Instant::now() + Duration::from_secs(1800);
    let mut workers = Vec::with_capacity(DRAIN_WORKERS);
    for w in 0..DRAIN_WORKERS {
        let shard = Arc::clone(&shard);
        let drained = Arc::clone(&drained);
        let target = params.drain_jobs;
        workers.push(tokio::spawn(async move {
            let worker_id = format!("drain-worker-{w}");
            while drained.load(Ordering::Relaxed) < target && Instant::now() < deadline {
                let result = shard
                    .dequeue(&worker_id, TASK_GROUP, DEQUEUE_BATCH)
                    .await
                    .expect("dequeue");
                for task in &result.tasks {
                    shard
                        .report_attempt_outcome(
                            task.attempt().task_id(),
                            AttemptOutcome::Success { result: Vec::new() },
                        )
                        .await
                        .expect("report outcome");
                }
                drained.fetch_add(result.tasks.len(), Ordering::Relaxed);
            }
        }));
    }
    for worker in workers {
        worker.await.expect("drain worker");
    }
    let elapsed = started.elapsed();
    let counters = Counters::read(&shard, &counts).since(before);
    let drained = drained.load(Ordering::Relaxed);
    shard.close().await.expect("close run shard");
    let _ = std::fs::remove_dir_all(&run_path);

    RunResult {
        shape,
        drain_rows,
        drained,
        elapsed,
        counters,
    }
}

/// Point-read locality, isolated from the rest of the drain: read one row
/// family for `drain_jobs` consecutive jobs in enqueue order and count what
/// that loads.
async fn probe(
    root: &Path,
    shape: IdShape,
    block_cache_bytes: u64,
    meta_cache_bytes: u64,
    params: &Params,
) {
    let run_dir = format!("{}-probe", shape.name());
    let run_path = root.join(&run_dir);
    let _ = std::fs::remove_dir_all(&run_path);
    copy_dir(&root.join(fixture_dir(shape, DrainRows::Off)), &run_path);
    let counts = Arc::new(ReadCounts::default());
    let store: Arc<dyn ObjectStore> = Arc::new(CountingStore {
        inner: local_store(root),
        counts: Arc::clone(&counts),
    });
    let shard = open_shard(
        &run_dir,
        store,
        Phase::Measure {
            block_cache_bytes,
            meta_cache_bytes,
        },
        DrainRows::Off.config(),
    )
    .await;
    shard.stop_grant_scanner();
    wait_for_quiet(&shard, &counts).await;

    type KeyFn = fn(&str, &str) -> Vec<u8>;
    let families: [(&str, KeyFn); 2] = [
        ("JOB_STATUS", silo::keys::job_status_key),
        ("JOB_INFO", silo::keys::job_info_key),
    ];
    // Jobs past the ones the fixture already granted.
    let first = params.concurrency;
    for (family, key_fn) in families {
        counts.reset_distinct();
        let before = Counters::read(&shard, &counts);
        for i in first..first + params.drain_jobs {
            let found = shard
                .db()
                .get(key_fn(TENANT, &shape.job_id(i)))
                .await
                .expect("probe get");
            assert!(found.is_some(), "probe row missing");
        }
        let c = Counters::read(&shard, &counts).since(before);
        let n = params.drain_jobs as f64;
        println!(
            "probe {:<8} {:<11} per get: block miss {:.3}  idx miss {:.3}  filter miss {:.3}  store KiB {:.2}  distinct ranges {:.3}",
            shape.name(),
            family,
            c.data_block_miss as f64 / n,
            c.index_miss as f64 / n,
            c.filter_miss as f64 / n,
            c.store_bytes as f64 / 1024.0 / n,
            c.store_distinct as f64 / n,
        );
    }
    shard.close().await.expect("close probe shard");
    let _ = std::fs::remove_dir_all(&run_path);
}

fn print_results(results: &[RunResult]) {
    println!();
    println!("Per dequeued job (reads over the drain / jobs dequeued):");
    println!(
        "{:<8} {:<11} {:>7} {:>8} {:>10} {:>9} {:>10} {:>9} {:>9} {:>9} {:>6} {:>6}",
        "ids",
        "drain rows",
        "jobs",
        "jobs/s",
        "block miss",
        "idx miss",
        "filt miss",
        "store rd",
        "store KiB",
        "distinct",
        "gets",
        "scans",
    );
    for r in results {
        let n = r.drained.max(1) as f64;
        let c = &r.counters;
        println!(
            "{:<8} {:<11} {:>7} {:>8.0} {:>10.2} {:>9.3} {:>10.3} {:>9.2} {:>9.1} {:>9.2} {:>6.2} {:>6.2}",
            r.shape.name(),
            r.drain_rows.name(),
            r.drained,
            r.drained as f64 / r.elapsed.as_secs_f64(),
            c.data_block_miss as f64 / n,
            c.index_miss as f64 / n,
            c.filter_miss as f64 / n,
            c.store_requests as f64 / n,
            c.store_bytes as f64 / 1024.0 / n,
            c.store_distinct as f64 / n,
            c.gets as f64 / n,
            c.scans as f64 / n,
        );
    }
}

#[tokio::main]
async fn main() {
    let params = Params {
        jobs: env_usize("BACKLOG_JOBS", 200_000),
        drain_jobs: env_usize("BACKLOG_DRAIN_JOBS", 20_000),
        payload_bytes: env_usize("BACKLOG_PAYLOAD_BYTES", 1024),
        concurrency: env_usize("BACKLOG_CONCURRENCY", 50),
        spacing_ms: env_usize("BACKLOG_ENQUEUE_SPACING_MS", 7),
    };
    let shapes: Vec<IdShape> = std::env::var("BACKLOG_ID_SHAPES")
        .unwrap_or_else(|_| "random,ordered".to_string())
        .split(',')
        .filter_map(IdShape::parse)
        .collect();
    let drain_row_states: Vec<DrainRows> = std::env::var("BACKLOG_DRAIN_ROWS")
        .unwrap_or_else(|_| "off,native,backfilled".to_string())
        .split(',')
        .filter_map(DrainRows::parse)
        .collect();
    let block_cache_bytes = env_usize("BACKLOG_BLOCK_CACHE_BYTES", 1024 * 1024) as u64;
    let meta_cache_bytes = env_usize("BACKLOG_META_CACHE_BYTES", 2 * 1024 * 1024) as u64;

    let root = PathBuf::from(ROOT);
    std::fs::create_dir_all(&root).expect("create bench root");

    println!(
        "backlog drain: {} jobs, drain {}, payload {} B, concurrency {}, block cache {} KiB, meta cache {} KiB",
        params.jobs,
        params.drain_jobs,
        params.payload_bytes,
        params.concurrency,
        block_cache_bytes / 1024,
        meta_cache_bytes / 1024,
    );

    let mut results = Vec::new();
    let mut built = HashSet::new();
    for shape in shapes {
        build_fixture(&root, shape, DrainRows::Off, &params, &mut built).await;
        probe(&root, shape, block_cache_bytes, meta_cache_bytes, &params).await;
        for &drain_rows in &drain_row_states {
            // Ordered ids are the control for the layout without drain rows.
            if shape == IdShape::Ordered && drain_rows != DrainRows::Off {
                continue;
            }
            build_fixture(&root, shape, drain_rows, &params, &mut built).await;
            println!("run {} / drain rows {}", shape.name(), drain_rows.name());
            let result = measure(
                &root,
                shape,
                drain_rows,
                block_cache_bytes,
                meta_cache_bytes,
                &params,
            )
            .await;
            println!("  drained {} in {:.1?}", result.drained, result.elapsed);
            results.push(result);
        }
    }
    print_results(&results);
}
