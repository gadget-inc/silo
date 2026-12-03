//! A Waiting listing over a tenant whose enqueue-time ranges hold many jobs
//! that are not due: first attempts enqueued in the past whose start is in
//! the future, as an import writes them. The listing reads the due set from
//! the status/time index instead of walking every such job, and returns
//! exactly what the unindexed paths return.

mod test_helpers;

use std::sync::Arc;

use datafusion::arrow::array::{Array, Int64Array, StringArray};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::common::ScalarValue;
use silo::job_attempt::AttemptOutcome;
use silo::job_store_shard::import::ImportJobParams;
use silo::job_store_shard::{
    ENQUEUE_TIME_INDEX_VERSION, JobStoreShard, METADATA_ENQUEUE_TIME_INDEX_VERSION,
    MOVED_START_LIST_VERSION, STATUS_ENQUEUE_TIME_INDEX_VERSION,
};
use silo::query::ShardQueryEngine;
use silo::retry::RetryPolicy;
use test_helpers::*;

const HOUR_MS: i64 = 3_600_000;
const PRIORITIES: [u8; 2] = [10, 40];
const INDEXED_VERSIONS: [u8; 3] = [
    STATUS_ENQUEUE_TIME_INDEX_VERSION,
    METADATA_ENQUEUE_TIME_INDEX_VERSION,
    MOVED_START_LIST_VERSION,
];

fn utf8(s: &str) -> ScalarValue {
    ScalarValue::Utf8(Some(s.to_string()))
}

fn int(v: i64) -> ScalarValue {
    ScalarValue::Int64(Some(v))
}

async fn collect(
    engine: &ShardQueryEngine,
    query: &str,
    params: &[ScalarValue],
) -> Vec<RecordBatch> {
    engine
        .sql(query)
        .await
        .expect("sql")
        .with_param_values(params.to_vec())
        .expect("bind")
        .collect()
        .await
        .expect("collect")
}

async fn ids(engine: &ShardQueryEngine, query: &str, params: &[ScalarValue]) -> Vec<String> {
    let mut out = Vec::new();
    for batch in collect(engine, query, params).await {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("id column");
        out.extend((0..batch.num_rows()).map(|i| ids.value(i).to_string()));
    }
    out
}

async fn count_of(engine: &ShardQueryEngine, query: &str, params: &[ScalarValue]) -> usize {
    let batches = collect(engine, query, params).await;
    let counts = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count column");
    counts.value(0) as usize
}

async fn set_version(shard: &JobStoreShard, version: u8) {
    shard
        .set_listing_index_version(version)
        .await
        .expect("set marker");
}

fn import(id: String, priority: u8, enqueue_time_ms: i64, start_at_ms: i64) -> ImportJobParams {
    ImportJobParams {
        id,
        priority,
        enqueue_time_ms,
        start_at_ms,
        retry_policy: None,
        payload: msgpack_payload(&serde_json::json!({"imported": true})),
        limits: vec![],
        metadata: None,
        task_group: "default".to_string(),
        attempts: vec![],
    }
}

/// Import `count` first attempts `deferred-{i:05}`, enqueued a millisecond
/// apart from a minute ago backwards and starting in an hour, spread over
/// the priorities. One import per job, run concurrently: an import commits
/// each job durably before the next.
async fn import_deferred(shard: &JobStoreShard, count: usize) {
    use futures::StreamExt;
    let now = now_ms();
    futures::stream::iter((0..count).map(|i| async move {
        let job = import(
            format!("deferred-{i:05}"),
            PRIORITIES[i % PRIORITIES.len()],
            now - 60_000 - i as i64,
            now + HOUR_MS,
        );
        let results = shard.import_jobs("-", vec![job]).await.expect("import");
        assert!(results.iter().all(|r| r.success), "{results:?}");
    }))
    .buffer_unordered(64)
    .collect::<Vec<()>>()
    .await;
}

/// Enqueue `count` due first attempts `{prefix}-{i:05}` a millisecond apart
/// from `newest_ms` backwards, spread over the priorities.
async fn enqueue_due(shard: &JobStoreShard, prefix: &str, count: usize, newest_ms: i64) {
    use futures::StreamExt;
    futures::stream::iter((0..count).map(|i| async move {
        shard
            .enqueue(
                "-",
                Some(format!("{prefix}-{i:05}")),
                PRIORITIES[i % PRIORITIES.len()],
                newest_ms - i as i64,
                None,
                msgpack_payload(&serde_json::json!({ "i": i })),
                vec![],
                None,
                "default",
            )
            .await
            .expect("enqueue");
    }))
    .buffer_unordered(32)
    .collect::<Vec<()>>()
    .await;
}

/// A job whose first attempt failed and whose retry is due at once: a
/// Waiting row of the retry segment. Call on a shard with no other due job.
async fn seed_due_retry(shard: &JobStoreShard) {
    shard
        .enqueue(
            "-",
            Some("retry".to_string()),
            PRIORITIES[0],
            now_ms() - 2 * HOUR_MS,
            Some(RetryPolicy {
                retry_count: 3,
                initial_interval_ms: 0,
                max_interval_ms: 1,
                randomize_interval: false,
                backoff_factor: 1.0,
            }),
            msgpack_payload(&serde_json::json!({})),
            vec![],
            None,
            "default",
        )
        .await
        .expect("enqueue");
    for task_id in dequeue_task_ids_until(shard, "worker", "default", 1).await {
        shard
            .report_attempt_outcome(
                &task_id,
                AttemptOutcome::Error {
                    error_code: "E".to_string(),
                    error: vec![],
                },
            )
            .await
            .expect("report");
    }
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
}

/// Due jobs on both sides of the deferred block in listing order: five
/// newer than every deferred job, five older, one imported with a past
/// start, and a due retry.
async fn seed_due_around_deferred(shard: &JobStoreShard) -> usize {
    seed_due_retry(shard).await;
    let now = now_ms();
    enqueue_due(shard, "recent", 5, now - 1_000).await;
    enqueue_due(shard, "old", 5, now - HOUR_MS).await;
    let results = shard
        .import_jobs(
            "-",
            vec![import(
                "imported-due".to_string(),
                PRIORITIES[1],
                now - 30 * 60_000,
                now - 1_000,
            )],
        )
        .await
        .expect("import");
    assert!(results.iter().all(|r| r.success));
    12
}

const TAB: &str = "SELECT id FROM jobs WHERE tenant = $1 AND status_kind = $2 \
                   ORDER BY enqueue_time_ms DESC, id ASC LIMIT $3 OFFSET $4";
const PINNED_TAB: &str = "SELECT id FROM jobs WHERE tenant = $1 AND status_kind = $2 AND priority = $3 \
                          ORDER BY enqueue_time_ms DESC, id ASC LIMIT $4 OFFSET $5";
const FIRST_ATTEMPT_TAB: &str = "SELECT id FROM jobs WHERE tenant = $1 AND status_kind = $2 AND current_attempt = 1 \
                                 ORDER BY enqueue_time_ms DESC, id ASC LIMIT $3 OFFSET $4";
const RETRY_TAB: &str = "SELECT id FROM jobs WHERE tenant = $1 AND status_kind = $2 AND current_attempt > 1 \
                         ORDER BY enqueue_time_ms DESC, id ASC LIMIT $3 OFFSET $4";
const CAPPED_COUNT: &str =
    "SELECT COUNT(*) FROM (SELECT id FROM jobs WHERE tenant = $1 AND status_kind = $2 LIMIT 10000)";

/// The env this guards: hundreds of thousands of imported first attempts
/// enqueued in the past and starting in the future, and a handful of due
/// jobs. Every deferred job sits in the range a Waiting listing walks, at
/// every listing-index version; the listing stops walking them and reads
/// the due set.
#[silo::test]
async fn waiting_listing_among_thousands_of_deferred_jobs_reads_the_due_set() {
    let (_tmp, shard, metrics) = open_temp_shard_with_metrics().await;
    let due = seed_due_around_deferred(&shard).await;
    let deferred = 10_000usize;
    import_deferred(&shard, deferred).await;
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");
    let shard_name = shard.name().to_string();
    let waiting = |tail: &[ScalarValue]| {
        let mut params = vec![utf8("-"), utf8("Waiting")];
        params.extend_from_slice(tail);
        params
    };
    let shapes: Vec<(&str, Vec<ScalarValue>)> = vec![
        (TAB, waiting(&[int(100), int(0)])),
        (TAB, waiting(&[int(4), int(3)])),
        (
            PINNED_TAB,
            waiting(&[int(PRIORITIES[0] as i64), int(100), int(0)]),
        ),
        (
            PINNED_TAB,
            waiting(&[int(PRIORITIES[1] as i64), int(100), int(0)]),
        ),
        (FIRST_ATTEMPT_TAB, waiting(&[int(100), int(0)])),
        (RETRY_TAB, waiting(&[int(100), int(0)])),
    ];

    set_version(&shard, ENQUEUE_TIME_INDEX_VERSION).await;
    let mut baselines = Vec::new();
    for (query, params) in &shapes {
        baselines.push(ids(&engine, query, params).await);
    }
    assert_eq!(baselines[0].len(), due);
    assert_eq!(
        &baselines[0][..5],
        &[
            "recent-00000",
            "recent-00001",
            "recent-00002",
            "recent-00003",
            "recent-00004"
        ]
    );
    assert_eq!(baselines[5], ["retry"]);

    for version in INDEXED_VERSIONS {
        set_version(&shard, version).await;
        for ((query, params), baseline) in shapes.iter().zip(&baselines) {
            let keys_before = metrics.query_scanned_keys_value(&shard_name);
            let rows = ids(&engine, query, params).await;
            let keys = metrics.query_scanned_keys_value(&shard_name) - keys_before;
            assert_eq!(
                &rows, baseline,
                "version {version}: {query} with {params:?}"
            );
            assert!(
                keys < (deferred * 9 / 10) as f64,
                "version {version}: {query} with {params:?} scanned {keys} keys among {deferred} deferred jobs"
            );
        }

        // Paging has no gaps or duplicates.
        let mut paged = Vec::new();
        for offset in (0..due).step_by(5) {
            paged.extend(ids(&engine, TAB, &waiting(&[int(5), int(offset as i64)])).await);
        }
        assert_eq!(paged, baselines[0], "version {version}");

        // The capped count the IDE runs.
        let keys_before = metrics.query_scanned_keys_value(&shard_name);
        let counted = count_of(&engine, CAPPED_COUNT, &waiting(&[])).await;
        let keys = metrics.query_scanned_keys_value(&shard_name) - keys_before;
        assert_eq!(counted, due, "version {version}");
        assert!(
            keys < (deferred * 9 / 10) as f64,
            "version {version}: capped count scanned {keys} keys among {deferred} deferred jobs"
        );
    }
}

/// A projection of job-record columns hydrates the same rows whether the
/// ranges are walked to the end or the due set is read.
#[silo::test]
async fn hydrated_waiting_listing_among_thousands_of_deferred_jobs_reads_the_due_set() {
    let (_tmp, shard, metrics) = open_temp_shard_with_metrics().await;
    seed_due_around_deferred(&shard).await;
    let deferred = 10_000usize;
    import_deferred(&shard, deferred).await;
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");
    let shard_name = shard.name().to_string();
    let shapes: Vec<(&str, Vec<ScalarValue>)> = vec![
        (
            "SELECT id, current_attempt, next_attempt_starts_after_ms, payload FROM jobs \
             WHERE tenant = $1 AND status_kind = $2 ORDER BY id",
            vec![utf8("-"), utf8("Waiting")],
        ),
        (
            "SELECT id, current_attempt, payload FROM jobs \
             WHERE tenant = $1 AND status_kind = $2 AND priority = $3 ORDER BY id",
            vec![utf8("-"), utf8("Waiting"), int(PRIORITIES[1] as i64)],
        ),
    ];

    for (query, params) in &shapes {
        set_version(&shard, ENQUEUE_TIME_INDEX_VERSION).await;
        let baseline = pretty_format_batches(&collect(&engine, query, params).await)
            .expect("format")
            .to_string();
        for version in INDEXED_VERSIONS {
            set_version(&shard, version).await;
            let keys_before = metrics.query_scanned_keys_value(&shard_name);
            let rows = pretty_format_batches(&collect(&engine, query, params).await)
                .expect("format")
                .to_string();
            let keys = metrics.query_scanned_keys_value(&shard_name) - keys_before;
            assert_eq!(rows, baseline, "version {version}: {query}");
            assert!(
                keys < (deferred * 9 / 10) as f64,
                "version {version}: {query} scanned {keys} keys among {deferred} deferred jobs"
            );
        }
    }
}

/// A tenant with more due jobs than the due set reads keeps walking its
/// ranges, and lists the same rows.
#[silo::test]
async fn waiting_listing_with_a_large_due_backlog_keeps_walking() {
    let (_tmp, shard) = open_temp_shard().await;
    import_deferred(&shard, 9_000).await;
    let now = now_ms();
    // Older than every deferred job, so the walk passes all of them first.
    enqueue_due(&shard, "backlog", 4_200, now - HOUR_MS).await;
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");
    let params = [utf8("-"), utf8("Waiting"), int(10_000), int(0)];

    set_version(&shard, ENQUEUE_TIME_INDEX_VERSION).await;
    let baseline = ids(&engine, TAB, &params).await;
    assert_eq!(baseline.len(), 4_200);
    for version in INDEXED_VERSIONS {
        set_version(&shard, version).await;
        assert_eq!(
            ids(&engine, TAB, &params).await,
            baseline,
            "version {version}"
        );
        assert_eq!(
            count_of(&engine, CAPPED_COUNT, &params[..2]).await,
            4_200,
            "version {version}"
        );
    }
}
