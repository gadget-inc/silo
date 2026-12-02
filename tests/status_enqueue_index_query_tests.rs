//! The jobs scanner's status-segmented enqueue-time index path: the IDE tab
//! shapes with bound parameters, served key-only in enqueue order on a
//! version-2 shard, returning exactly what the unindexed paths return.

mod test_helpers;

use std::sync::Arc;

use datafusion::arrow::array::{Array, StringArray};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::common::ScalarValue;
use silo::job_attempt::AttemptOutcome;
use silo::job_store_shard::{
    ENQUEUE_TIME_INDEX_VERSION, JobStoreShard, METADATA_ENQUEUE_TIME_INDEX_VERSION,
    MOVED_START_LIST_VERSION, STATUS_ENQUEUE_TIME_INDEX_VERSION,
};
use silo::query::ShardQueryEngine;
use test_helpers::*;

const LISTING_LABEL: &str = "path=StatusEnqueueTimeIndex";
const PRIORITIES: [u8; 4] = [0, 5, 50, 99];

fn utf8(s: &str) -> ScalarValue {
    ScalarValue::Utf8(Some(s.to_string()))
}

fn int(v: i64) -> ScalarValue {
    ScalarValue::Int64(Some(v))
}

/// Seed `count` jobs across four priorities, three jobs per enqueue
/// millisecond, with a few negative enqueue times, and spread them over
/// Succeeded, Failed, Running, Cancelled, and future-Scheduled.
async fn seed(shard: &JobStoreShard, count: usize) {
    let now = now_ms();
    let mut pending: Vec<(String, usize)> = Vec::new();
    for i in 0..count {
        let id = format!("job-{i:04}");
        let priority = PRIORITIES[i % PRIORITIES.len()];
        let enqueue_time = match i % 23 {
            0 => -5,
            1 => -1,
            _ => now - 60_000 - ((i / 3) as i64) * 1_000,
        };
        let future = i % 5 == 4;
        let start = if future {
            now + 3_600_000
        } else {
            enqueue_time
        };
        shard
            .enqueue(
                "-",
                Some(id.clone()),
                priority,
                start,
                None,
                msgpack_payload(&serde_json::json!({"i": i})),
                vec![],
                None,
                "default",
            )
            .await
            .expect("enqueue");
        match i % 5 {
            3 => shard.cancel_job("-", &id).await.expect("cancel"),
            4 => {}
            _ => pending.push((id, i)),
        }
    }
    let mut leased: Vec<silo::task::LeasedTask> = Vec::new();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while leased.len() < pending.len() {
        let batch = shard
            .dequeue("worker", "default", pending.len() - leased.len())
            .await
            .expect("dequeue")
            .tasks;
        leased.extend(batch);
        assert!(
            std::time::Instant::now() < deadline,
            "timed out leasing {} tasks",
            pending.len()
        );
        if leased.len() < pending.len() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }
    for task in &leased {
        let (_, i) = pending
            .iter()
            .find(|(id, _)| id == task.job().id())
            .expect("leased job was pending");
        let outcome = match i % 5 {
            0 => AttemptOutcome::Success { result: vec![] },
            1 => AttemptOutcome::Error {
                error_code: "E".to_string(),
                error: vec![],
            },
            // Running jobs stay leased.
            _ => continue,
        };
        shard
            .report_attempt_outcome(task.attempt().task_id(), outcome)
            .await
            .expect("report");
    }
}

async fn set_version(shard: &JobStoreShard, version: u8) {
    shard
        .set_listing_index_version(version)
        .await
        .expect("set marker");
}

async fn collect(
    engine: &ShardQueryEngine,
    query: &str,
    params: &[ScalarValue],
) -> Vec<RecordBatch> {
    let df = engine.sql(query).await.expect("sql");
    let df = if params.is_empty() {
        df
    } else {
        df.with_param_values(params.to_vec()).expect("bind")
    };
    df.collect().await.expect("collect")
}

/// The `SiloExecutionPlan` line of the query's EXPLAIN output.
async fn plan_line(engine: &ShardQueryEngine, query: &str, params: &[ScalarValue]) -> String {
    let df = engine.sql(query).await.expect("sql");
    let df = if params.is_empty() {
        df
    } else {
        df.with_param_values(params.to_vec()).expect("bind")
    };
    let batches = df
        .explain(false, false)
        .expect("explain")
        .collect()
        .await
        .expect("collect");
    let mut text = String::new();
    for batch in batches {
        for col in batch.columns() {
            if let Some(arr) = col.as_any().downcast_ref::<StringArray>() {
                for i in 0..arr.len() {
                    if !arr.is_null(i) {
                        text.push_str(arr.value(i));
                        text.push('\n');
                    }
                }
            }
        }
    }
    text.lines()
        .find(|l| l.contains("SiloExecutionPlan:"))
        .unwrap_or_else(|| panic!("no SiloExecutionPlan line in EXPLAIN:\n{text}"))
        .trim()
        .to_string()
}

/// The full EXPLAIN output, for assertions about nodes above the scan.
async fn explain_text(engine: &ShardQueryEngine, query: &str, params: &[ScalarValue]) -> String {
    let df = engine.sql(query).await.expect("sql");
    let df = if params.is_empty() {
        df
    } else {
        df.with_param_values(params.to_vec()).expect("bind")
    };
    let batches = df
        .explain(false, false)
        .expect("explain")
        .collect()
        .await
        .expect("collect");
    let mut text = String::new();
    for batch in batches {
        for col in batch.columns() {
            if let Some(arr) = col.as_any().downcast_ref::<StringArray>() {
                for i in 0..arr.len() {
                    if !arr.is_null(i) {
                        text.push_str(arr.value(i));
                        text.push('\n');
                    }
                }
            }
        }
    }
    text
}

fn ids_of(batches: &[RecordBatch]) -> Vec<String> {
    let mut out = Vec::new();
    for batch in batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("id column");
        for i in 0..batch.num_rows() {
            out.push(ids.value(i).to_string());
        }
    }
    out
}

async fn ids(engine: &ShardQueryEngine, query: &str, params: &[ScalarValue]) -> Vec<String> {
    ids_of(&collect(engine, query, params).await)
}

/// Assert the query returns the same rows in the same order at version 2,
/// and at version 4 (a Waiting or Scheduled listing reads the moved-start
/// list), as at version 1, and return the version-2 rows. Leaves the shard
/// at version 2.
async fn assert_same_as_version_1(
    shard: &JobStoreShard,
    engine: &ShardQueryEngine,
    query: &str,
    params: &[ScalarValue],
) -> Vec<String> {
    set_version(shard, ENQUEUE_TIME_INDEX_VERSION).await;
    let line = plan_line(engine, query, params).await;
    assert!(
        !line.contains(LISTING_LABEL),
        "{query}: version 1 must not take the listing path: {line}"
    );
    let baseline = ids(engine, query, params).await;

    set_version(shard, MOVED_START_LIST_VERSION).await;
    let moved = ids(engine, query, params).await;
    assert_eq!(moved, baseline, "{query} with {params:?} at version 4");

    set_version(shard, STATUS_ENQUEUE_TIME_INDEX_VERSION).await;
    let indexed = ids(engine, query, params).await;
    assert_eq!(indexed, baseline, "{query} with {params:?}");
    indexed
}

/// The IDE tab shape: `$1` is the tenant, `$2` the status, then an optional
/// priority pin, then the limit and offset, every value bound.
fn tab_query(status_predicate: &str, priority: bool) -> String {
    let (pin, limit, offset) = if priority {
        (" AND priority = $3", "$4", "$5")
    } else {
        ("", "$3", "$4")
    };
    format!(
        "SELECT id FROM jobs WHERE tenant = $1 AND {status_predicate}{pin} \
         ORDER BY enqueue_time_ms DESC, id ASC LIMIT {limit} OFFSET {offset}"
    )
}

#[silo::test]
async fn stored_status_tabs_match_version_1_and_take_the_listing_path() {
    let (_tmp, shard) = open_temp_shard().await;
    seed(&shard, 120).await;
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");

    for status in ["Running", "Succeeded", "Failed", "Cancelled"] {
        for priority in [None, Some(5i64), Some(50)] {
            for (limit, offset) in [(100, 0), (7, 0), (7, 5), (3, 20)] {
                let query = tab_query("status_kind = $2", priority.is_some());
                let mut params = vec![utf8("-"), utf8(status)];
                if let Some(p) = priority {
                    params.push(int(p));
                }
                params.push(int(limit));
                params.push(int(offset));
                let rows = assert_same_as_version_1(&shard, &engine, &query, &params).await;
                assert!(
                    rows.len() <= limit as usize,
                    "{query}: {} rows over limit {limit}",
                    rows.len()
                );
                let line = plan_line(&engine, &query, &params).await;
                assert!(
                    line.contains(LISTING_LABEL),
                    "{query} with {params:?}: expected the listing path, got {line}"
                );
                assert!(line.contains(&format!("segments=[{status}]")), "{line}");
                if let Some(p) = priority {
                    assert!(line.contains(&format!("priority={p}")), "{line}");
                }
            }
        }
    }
}

#[silo::test]
async fn priority_pin_is_recognized_in_every_shape_datafusion_emits() {
    let (_tmp, shard) = open_temp_shard().await;
    seed(&shard, 60).await;
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");
    set_version(&shard, STATUS_ENQUEUE_TIME_INDEX_VERSION).await;
    let order = "ORDER BY enqueue_time_ms DESC, id ASC";

    let expected = ids(
        &engine,
        &format!("SELECT id FROM jobs WHERE tenant = '-' AND status_kind = 'Failed' AND priority = 5 {order}"),
        &[],
    )
    .await;
    assert!(!expected.is_empty());
    let shapes: Vec<(String, Vec<ScalarValue>)> = vec![
        (
            format!(
                "SELECT id FROM jobs WHERE tenant = '-' AND status_kind = 'Failed' AND 5 = priority {order}"
            ),
            vec![],
        ),
        (
            format!(
                "SELECT id FROM jobs WHERE tenant = '-' AND status_kind = 'Failed' AND priority = $1 {order}"
            ),
            vec![int(5)],
        ),
        (
            format!(
                "SELECT id FROM jobs WHERE tenant = '-' AND status_kind = 'Failed' AND $1 = priority {order}"
            ),
            vec![int(5)],
        ),
        (
            format!(
                "SELECT id FROM jobs WHERE tenant = '-' AND status_kind = 'Failed' AND CAST(priority AS BIGINT) = 5 {order}"
            ),
            vec![],
        ),
    ];
    for (query, params) in &shapes {
        let line = plan_line(&engine, query, params).await;
        assert!(
            line.contains(LISTING_LABEL) && line.contains("priority=5"),
            "{query}: {line}"
        );
        assert_eq!(ids(&engine, query, params).await, expected, "{query}");
    }

    let out_of_range = format!(
        "SELECT id FROM jobs WHERE tenant = '-' AND status_kind = 'Failed' AND priority = $1 {order}"
    );
    let line = plan_line(&engine, &out_of_range, &[int(500)]).await;
    assert!(
        line.contains(LISTING_LABEL) && line.contains("priority=500"),
        "{line}"
    );
    assert!(ids(&engine, &out_of_range, &[int(500)]).await.is_empty());
}

#[silo::test]
async fn version_1_takes_an_unindexed_path_and_version_2_plans_no_sort_or_filter() {
    let (_tmp, shard) = open_temp_shard().await;
    seed(&shard, 40).await;
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");
    let shapes = [
        (tab_query("status_kind = $2", false), vec![utf8("-"), utf8("Failed"), int(10), int(5)]),
        (
            tab_query("status_kind = $2", true),
            vec![utf8("-"), utf8("Succeeded"), int(50), int(10), int(0)],
        ),
        (
            tab_query("status_kind IN ($2, 'Running')", false),
            vec![utf8("-"), utf8("Cancelled"), int(10), int(0)],
        ),
        (
            "SELECT id FROM jobs WHERE tenant = $1 AND priority = $2 ORDER BY enqueue_time_ms DESC, id ASC LIMIT $3 OFFSET $4".to_string(),
            vec![utf8("-"), int(99), int(10), int(3)],
        ),
    ];
    for (query, params) in &shapes {
        set_version(&shard, ENQUEUE_TIME_INDEX_VERSION).await;
        let line = plan_line(&engine, query, params).await;
        assert!(
            line.contains("path=JobPairs")
                || line.contains("path=EnqueueTimeIndex")
                || line.contains("path=FullScanJoin"),
            "{query}: version 1 takes an unindexed path, got {line}"
        );

        set_version(&shard, STATUS_ENQUEUE_TIME_INDEX_VERSION).await;
        let text = explain_text(&engine, query, params).await;
        assert!(text.contains(LISTING_LABEL), "{query}:\n{text}");
        assert!(
            !text.contains("SortExec"),
            "{query}: sort above the scan:\n{text}"
        );
        assert!(
            !text.contains("FilterExec"),
            "{query}: filter above the scan:\n{text}"
        );
    }
}

#[silo::test]
async fn in_list_of_stored_kinds_is_merged_across_segments() {
    let (_tmp, shard) = open_temp_shard().await;
    seed(&shard, 90).await;
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");
    let query = tab_query("status_kind IN ($2, $3)", false)
        .replace("LIMIT $3 OFFSET $4", "LIMIT $4 OFFSET $5");
    let params = [utf8("-"), utf8("Failed"), utf8("Running"), int(200), int(0)];
    let rows = assert_same_as_version_1(&shard, &engine, &query, &params).await;
    assert!(rows.len() > 20, "{}", rows.len());
    let line = plan_line(&engine, &query, &params).await;
    assert!(
        line.contains(LISTING_LABEL) && line.contains("segments=[Failed,Running]"),
        "{line}"
    );
}

#[silo::test]
async fn pinned_shape_projecting_a_job_record_column_hydrates_only_matching_rows() {
    let (_tmp, shard) = open_temp_shard().await;
    seed(&shard, 60).await;
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");
    set_version(&shard, STATUS_ENQUEUE_TIME_INDEX_VERSION).await;
    let query = "SELECT id, priority, payload FROM jobs WHERE tenant = $1 AND status_kind = 'Failed' AND priority = $2";
    let params = [utf8("-"), int(50)];

    let line = plan_line(&engine, query, &params).await;
    assert!(
        line.contains("path=JobPairs") && line.contains("ListingIndex("),
        "{line}"
    );
    let batches = collect(&engine, query, &params).await;
    let text = pretty_format_batches(&batches).expect("format").to_string();
    let rows = ids_of(&batches);
    assert!(!rows.is_empty());
    for batch in &batches {
        let priorities = batch
            .column(1)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::UInt8Array>()
            .expect("priority column");
        for i in 0..batch.num_rows() {
            assert_eq!(priorities.value(i), 50, "{text}");
        }
    }
    set_version(&shard, ENQUEUE_TIME_INDEX_VERSION).await;
    let mut baseline = ids(&engine, query, &params).await;
    let mut got = rows;
    baseline.sort();
    got.sort();
    assert_eq!(got, baseline);
}

#[silo::test]
async fn pinned_tenant_shapes_never_take_the_counter_or_enqueue_time_paths() {
    let (_tmp, shard) = open_temp_shard().await;
    seed(&shard, 40).await;
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");
    let count = "SELECT COUNT(*) FROM jobs WHERE tenant = $1 AND priority = $2";
    let listing = "SELECT id, enqueue_time_ms FROM jobs WHERE tenant = $1 AND priority = $2";
    let params = [utf8("-"), int(5)];

    for version in [
        ENQUEUE_TIME_INDEX_VERSION,
        STATUS_ENQUEUE_TIME_INDEX_VERSION,
    ] {
        set_version(&shard, version).await;
        let line = plan_line(&engine, count, &params).await;
        assert!(
            !line.contains("path=CountFromCounters"),
            "v{version}: {line}"
        );
        let line = plan_line(&engine, listing, &params).await;
        assert!(
            !line.contains("path=EnqueueTimeIndex"),
            "v{version}: {line}"
        );
    }
    let line = plan_line(&engine, count, &params).await;
    assert!(line.contains(LISTING_LABEL), "{line}");
    let expected = ids(
        &engine,
        "SELECT id FROM jobs WHERE tenant = $1 AND priority = $2",
        &params,
    )
    .await
    .len();
    let batches = collect(&engine, count, &params).await;
    let counted = batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .expect("count")
                .values()
                .to_vec()
        })
        .sum::<i64>();
    assert_eq!(counted as usize, expected);
}

#[silo::test]
async fn priority_discovery_opens_one_arm_per_priority_present_within_the_key_budget() {
    let (_tmp, shard, metrics) = open_temp_shard_with_metrics().await;
    let now = now_ms();
    // Failed jobs at priorities 5 and 99 only; the other priorities exist in
    // other segments, so discovery must not open arms for them.
    for i in 0..40 {
        let priority = if i % 2 == 0 { 5 } else { 99 };
        shard
            .enqueue(
                "-",
                Some(format!("f-{i:03}")),
                priority,
                now - 60_000 - i as i64,
                None,
                msgpack_payload(&serde_json::json!({})),
                vec![],
                None,
                "default",
            )
            .await
            .expect("enqueue");
    }
    for i in 0..6 {
        shard
            .enqueue(
                "-",
                Some(format!("c-{i:03}")),
                PRIORITIES[i % 4],
                now + 60_000,
                None,
                msgpack_payload(&serde_json::json!({})),
                vec![],
                None,
                "default",
            )
            .await
            .expect("enqueue");
        shard
            .cancel_job("-", &format!("c-{i:03}"))
            .await
            .expect("cancel");
    }
    let task_ids = dequeue_task_ids_until(&shard, "w", "default", 40).await;
    for task_id in &task_ids {
        shard
            .report_attempt_outcome(
                task_id,
                AttemptOutcome::Error {
                    error_code: "E".to_string(),
                    error: vec![],
                },
            )
            .await
            .expect("report");
    }
    set_version(&shard, STATUS_ENQUEUE_TIME_INDEX_VERSION).await;
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");
    let shard_name = shard.name().to_string();

    let arms_before = metrics.query_listing_index_arms_value(&shard_name);
    let keys_before = metrics.query_scanned_keys_value(&shard_name);
    let rows = ids(
        &engine,
        &tab_query("status_kind = $2", false),
        &[utf8("-"), utf8("Failed"), int(10), int(5)],
    )
    .await;
    assert_eq!(rows.len(), 10);
    let arms = metrics.query_listing_index_arms_value(&shard_name) - arms_before;
    let keys = metrics.query_scanned_keys_value(&shard_name) - keys_before;
    assert_eq!(arms, 2.0, "one arm per priority present in the segment");
    // OFFSET + LIMIT, plus per arm one final chunk capped by the limit, plus
    // one discovery seek per arm.
    let budget = (5 + 10) + 2 * 15 + 2;
    assert!(
        keys <= budget as f64,
        "scanned {keys} keys, budget {budget}"
    );
}

#[silo::test]
async fn paging_across_same_millisecond_enqueues_has_no_gaps_or_duplicates() {
    let (_tmp, shard) = open_temp_shard().await;
    let now = now_ms() - 60_000;
    for i in 0..250 {
        shard
            .enqueue(
                "-",
                Some(format!("same-{i:04}")),
                PRIORITIES[i % 4],
                now,
                None,
                msgpack_payload(&serde_json::json!({})),
                vec![],
                None,
                "default",
            )
            .await
            .expect("enqueue");
    }
    for task_id in dequeue_task_ids_until(&shard, "w", "default", 250).await {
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
    set_version(&shard, STATUS_ENQUEUE_TIME_INDEX_VERSION).await;
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");
    let query = tab_query("status_kind = $2", false);

    let mut paged = Vec::new();
    for offset in [0, 100, 200] {
        let page = ids(
            &engine,
            &query,
            &[utf8("-"), utf8("Failed"), int(100), int(offset)],
        )
        .await;
        paged.extend(page);
    }
    let expected: Vec<String> = (0..250).map(|i| format!("same-{i:04}")).collect();
    assert_eq!(paged, expected);
}

#[silo::test]
async fn key_carried_projection_matches_the_unindexed_path() {
    let (_tmp, shard) = open_temp_shard().await;
    seed(&shard, 60).await;
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");
    let query = "SELECT status_kind, priority, enqueue_time_ms, tenant, shard_id, id FROM jobs \
                 WHERE tenant = $1 AND status_kind IN ($2, $3) ORDER BY enqueue_time_ms DESC, id ASC";
    let params = [utf8("-"), utf8("Failed"), utf8("Cancelled")];

    set_version(&shard, ENQUEUE_TIME_INDEX_VERSION).await;
    let baseline = pretty_format_batches(&collect(&engine, query, &params).await)
        .expect("format")
        .to_string();
    set_version(&shard, STATUS_ENQUEUE_TIME_INDEX_VERSION).await;
    assert!(
        plan_line(&engine, query, &params)
            .await
            .contains(LISTING_LABEL)
    );
    let indexed = pretty_format_batches(&collect(&engine, query, &params).await)
        .expect("format")
        .to_string();
    assert_eq!(indexed, baseline);
    assert!(indexed.contains("Failed") && indexed.contains("Cancelled"));
}

#[silo::test]
async fn shapes_outside_the_listing_strategy_keep_their_strategies_on_version_2() {
    let (_tmp, shard) = open_temp_shard().await;
    seed(&shard, 30).await;
    // Two Waiting jobs: past start, never dequeued.
    for i in 0..2 {
        shard
            .enqueue(
                "-",
                Some(format!("waiting-{i}")),
                5,
                now_ms() - 1_000,
                None,
                msgpack_payload(&serde_json::json!({})),
                vec![],
                Some(vec![("env".to_string(), "prod".to_string())]),
                "default",
            )
            .await
            .expect("enqueue");
    }
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");
    set_version(&shard, STATUS_ENQUEUE_TIME_INDEX_VERSION).await;

    let keeps: [(&str, &str); 6] = [
        (
            "SELECT id FROM jobs WHERE status_kind = 'Failed'",
            "Status(",
        ),
        (
            "SELECT id FROM jobs WHERE tenant = '-'",
            "path=EnqueueTimeIndex",
        ),
        (
            "SELECT id FROM jobs WHERE tenant = '-' AND id = 'job-0001' AND status_kind = 'Failed' AND priority = 5",
            "ExactId(",
        ),
        (
            "SELECT id FROM jobs WHERE tenant = '-' AND array_contains(element_at(metadata, 'env'), 'prod') AND priority = 5",
            "MetadataExact(",
        ),
        (
            "SELECT id FROM jobs WHERE tenant = '-' AND starts_with(array_any_value(element_at(metadata, 'env')), 'pr') AND status_kind = 'Waiting'",
            "MetadataPrefix(",
        ),
        (
            "SELECT id FROM jobs WHERE tenant = '-' AND (status_kind = 'Failed' OR (status_kind = 'Scheduled' AND current_attempt > 1))",
            "StatusUnion(",
        ),
    ];
    for (query, strategy) in keeps {
        let line = plan_line(&engine, query, &[]).await;
        assert!(
            line.contains(strategy) && !line.contains("ListingIndex("),
            "{query}: expected {strategy}, got {line}"
        );
    }
    let waiting = ids(
        &engine,
        "SELECT id FROM jobs WHERE tenant = '-' AND status_kind = 'Waiting' ORDER BY id",
        &[],
    )
    .await;
    assert_eq!(
        waiting,
        vec!["waiting-0".to_string(), "waiting-1".to_string()]
    );
}

#[silo::test]
async fn tenant_and_priority_shape_labels_scheduled_rows_from_the_entry_value() {
    let (_tmp, shard) = open_temp_shard().await;
    seed(&shard, 40).await;
    for i in 0..3 {
        shard
            .enqueue(
                "-",
                Some(format!("waiting-{i}")),
                99,
                now_ms() - 1_000 - i,
                None,
                msgpack_payload(&serde_json::json!({})),
                vec![],
                None,
                "default",
            )
            .await
            .expect("enqueue");
    }
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");
    let query = "SELECT id, status_kind FROM jobs WHERE tenant = $1 AND priority = $2 \
                 ORDER BY enqueue_time_ms DESC, id ASC";
    let params = [utf8("-"), int(99)];

    set_version(&shard, ENQUEUE_TIME_INDEX_VERSION).await;
    let baseline = pretty_format_batches(&collect(&engine, query, &params).await)
        .expect("format")
        .to_string();
    set_version(&shard, STATUS_ENQUEUE_TIME_INDEX_VERSION).await;
    let line = plan_line(&engine, query, &params).await;
    assert!(
        line.contains(LISTING_LABEL)
            && line.contains(
                "segments=[ScheduledFirst,ScheduledRetry,Running,Succeeded,Failed,Cancelled]"
            ),
        "{line}"
    );
    let indexed = pretty_format_batches(&collect(&engine, query, &params).await)
        .expect("format")
        .to_string();
    assert_eq!(indexed, baseline);
    assert!(
        indexed.contains("Waiting") && indexed.contains("Scheduled"),
        "{indexed}"
    );
}

#[silo::test]
async fn cluster_engine_applies_the_pin_on_a_version_2_shard() {
    use silo::cluster_query::ClusterQueryEngine;
    use silo::factory::ShardFactory;
    use silo::gubernator::MockGubernatorClient;
    use silo::settings::{Backend, DatabaseTemplate};
    use silo::shard_range::ShardMap;

    let base = tempfile::tempdir().unwrap();
    let template = DatabaseTemplate {
        backend: Backend::Fs,
        path: format!("{}/%shard%", base.path().to_string_lossy()),
        ..Default::default()
    };
    let factory = Arc::new(ShardFactory::new(
        template,
        MockGubernatorClient::new_arc(),
        None,
    ));
    let shard_map = ShardMap::create_initial(1).expect("shard map");
    let info = &shard_map.shards()[0];
    factory
        .open(&info.id, &info.range)
        .await
        .expect("open shard");
    let shard = factory.get(&info.id).expect("shard");
    seed(&shard, 40).await;
    set_version(&shard, STATUS_ENQUEUE_TIME_INDEX_VERSION).await;

    let engine = ClusterQueryEngine::new(Arc::clone(&factory), None)
        .await
        .expect("cluster engine");
    let batches = engine
        .sql("SELECT id, priority FROM jobs WHERE tenant = '-' AND status_kind = 'Failed' AND priority = 50 ORDER BY id")
        .await
        .expect("sql")
        .collect()
        .await
        .expect("collect");
    let rows = ids_of(&batches);
    assert!(!rows.is_empty());
    for batch in &batches {
        let priorities = batch
            .column(1)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::UInt8Array>()
            .expect("priority column");
        for i in 0..batch.num_rows() {
            assert_eq!(priorities.value(i), 50);
        }
    }
    let local = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");
    let expected = ids(
        &local,
        "SELECT id FROM jobs WHERE tenant = '-' AND status_kind = 'Failed' AND priority = 50 ORDER BY id",
        &[],
    )
    .await;
    assert_eq!(rows, expected);
}

/// Add first attempts and retries on both sides of the clock to a seeded
/// shard: waiting and future retries (failed once, rescheduled with a zero
/// or a long backoff), then waiting first attempts that are never dequeued.
async fn seed_scheduled(shard: &JobStoreShard) {
    let now = now_ms();
    for i in 0..12 {
        let backoff = if i < 6 { 0 } else { 3_600_000 };
        shard
            .enqueue(
                "-",
                Some(format!("retry-{i:02}")),
                PRIORITIES[i % 4],
                now - 60_000 - i as i64,
                Some(silo::retry::RetryPolicy {
                    retry_count: 3,
                    initial_interval_ms: backoff,
                    max_interval_ms: backoff.max(1),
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
    }
    for task_id in dequeue_task_ids_until(shard, "w", "default", 12).await {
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
    for i in 0..6 {
        shard
            .enqueue(
                "-",
                Some(format!("waiting-{i:02}")),
                PRIORITIES[i % 4],
                now - 30_000 - i as i64,
                None,
                msgpack_payload(&serde_json::json!({})),
                vec![],
                None,
                "default",
            )
            .await
            .expect("enqueue");
    }
}

fn scheduled_tab_shapes() -> Vec<(
    &'static str,
    &'static str,
    &'static str,
    &'static str,
    &'static str,
)> {
    // (status predicate, bound status, expected split, expected attempt, expected segments)
    vec![
        (
            "status_kind = $2 AND current_attempt = 1",
            "Scheduled",
            "split=future",
            "attempt=first",
            "segments=[ScheduledFirst]",
        ),
        (
            "status_kind = $2 AND current_attempt > 1",
            "Scheduled",
            "split=future",
            "attempt=retry",
            "segments=[ScheduledRetry]",
        ),
        (
            "status_kind = $2",
            "Waiting",
            "split=waiting",
            "attempt=none",
            "segments=[ScheduledFirst,ScheduledRetry]",
        ),
    ]
}

#[silo::test]
async fn scheduled_retrying_and_waiting_tabs_match_version_1_and_take_the_listing_path() {
    let (_tmp, shard) = open_temp_shard().await;
    seed(&shard, 60).await;
    seed_scheduled(&shard).await;
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");

    for (predicate, status, split, attempt, segments) in scheduled_tab_shapes() {
        for priority in [None, Some(0i64), Some(99)] {
            let query = tab_query(predicate, priority.is_some());
            let mut params = vec![utf8("-"), utf8(status)];
            if let Some(p) = priority {
                params.push(int(p));
            }
            params.push(int(100));
            params.push(int(0));
            let rows = assert_same_as_version_1(&shard, &engine, &query, &params).await;
            assert!(!rows.is_empty(), "{query} with {params:?} returned nothing");
            let line = plan_line(&engine, &query, &params).await;
            for expected in [LISTING_LABEL, split, attempt, segments] {
                assert!(
                    line.contains(expected),
                    "{query}: expected {expected} in {line}"
                );
            }
        }
    }
}

#[silo::test]
async fn waiting_scheduled_and_running_list_merges_three_segments_without_a_split() {
    let (_tmp, shard) = open_temp_shard().await;
    seed(&shard, 60).await;
    seed_scheduled(&shard).await;
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");
    let query = "SELECT id FROM jobs WHERE tenant = $1 AND status_kind IN ($2, $3, $4) \
                 ORDER BY enqueue_time_ms DESC, id ASC LIMIT $5 OFFSET $6";
    let params = [
        utf8("-"),
        utf8("Waiting"),
        utf8("Scheduled"),
        utf8("Running"),
        int(500),
        int(0),
    ];

    let rows = assert_same_as_version_1(&shard, &engine, query, &params).await;
    assert!(rows.iter().any(|id| id.starts_with("waiting-")));
    assert!(rows.iter().any(|id| id.starts_with("retry-")));
    assert!(rows.iter().any(|id| id.starts_with("job-")));
    let line = plan_line(&engine, query, &params).await;
    for expected in [
        LISTING_LABEL,
        "split=none",
        "segments=[ScheduledFirst,ScheduledRetry,Running]",
    ] {
        assert!(line.contains(expected), "expected {expected} in {line}");
    }
}

#[silo::test]
async fn scheduled_rows_are_filtered_and_labeled_by_one_snapshot() {
    let (_tmp, shard) = open_temp_shard().await;
    seed_scheduled(&shard).await;
    shard
        .enqueue(
            "-",
            Some("edge".to_string()),
            7,
            now_ms() + 400,
            None,
            msgpack_payload(&serde_json::json!({})),
            vec![],
            None,
            "default",
        )
        .await
        .expect("enqueue");
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");
    set_version(&shard, STATUS_ENQUEUE_TIME_INDEX_VERSION).await;

    let labels = |batches: Vec<RecordBatch>| -> Vec<(String, String)> {
        let mut out = Vec::new();
        for batch in batches {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("id");
            let kinds = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("status_kind");
            for i in 0..batch.num_rows() {
                out.push((ids.value(i).to_string(), kinds.value(i).to_string()));
            }
        }
        out
    };
    let edge = "SELECT id, status_kind FROM jobs WHERE tenant = $1 AND priority = $2";
    assert_eq!(
        labels(collect(&engine, edge, &[utf8("-"), int(7)]).await),
        vec![("edge".to_string(), "Scheduled".to_string())]
    );
    tokio::time::sleep(std::time::Duration::from_millis(600)).await;
    assert_eq!(
        labels(collect(&engine, edge, &[utf8("-"), int(7)]).await),
        vec![("edge".to_string(), "Waiting".to_string())]
    );

    // Every row a split admits carries that split's label.
    let waiting = "SELECT id, status_kind FROM jobs WHERE tenant = $1 AND status_kind = $2";
    let rows = labels(collect(&engine, waiting, &[utf8("-"), utf8("Waiting")]).await);
    assert!(rows.len() >= 7, "{rows:?}");
    assert!(rows.iter().all(|(_, kind)| kind == "Waiting"), "{rows:?}");
    let rows = labels(collect(&engine, waiting, &[utf8("-"), utf8("Scheduled")]).await);
    assert_eq!(rows.len(), 6, "{rows:?}");
    assert!(rows.iter().all(|(_, kind)| kind == "Scheduled"), "{rows:?}");
}

#[silo::test]
async fn attempt_pins_are_exact_only_under_the_listing_strategy() {
    let (_tmp, shard) = open_temp_shard().await;
    seed(&shard, 30).await;
    seed_scheduled(&shard).await;
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");
    let shapes = [
        ("current_attempt = 1", "attempt=first"),
        ("current_attempt > 1", "attempt=retry"),
        ("current_attempt >= 2", "attempt=retry"),
        ("1 = current_attempt", "attempt=first"),
        ("current_attempt = $3", "attempt=first"),
    ];
    for (pin, attempt) in shapes {
        let query = format!(
            "SELECT id FROM jobs WHERE tenant = $1 AND status_kind = $2 AND {pin} \
             ORDER BY enqueue_time_ms DESC, id ASC LIMIT 50"
        );
        let mut params = vec![utf8("-"), utf8("Scheduled")];
        if pin.contains("$3") {
            params.push(int(1));
        }
        set_version(&shard, ENQUEUE_TIME_INDEX_VERSION).await;
        let text = explain_text(&engine, &query, &params).await;
        assert!(
            text.contains("FilterExec") && text.contains("current_attempt"),
            "{query}: version 1 must re-apply the pin:\n{text}"
        );
        let baseline = ids(&engine, &query, &params).await;

        set_version(&shard, STATUS_ENQUEUE_TIME_INDEX_VERSION).await;
        let text = explain_text(&engine, &query, &params).await;
        assert!(
            text.contains(LISTING_LABEL) && text.contains(attempt),
            "{query}:\n{text}"
        );
        assert!(
            !text.contains("FilterExec"),
            "{query}: pin must be Exact:\n{text}"
        );
        assert_eq!(ids(&engine, &query, &params).await, baseline, "{query}");
    }
}

#[silo::test]
async fn pinned_scheduled_shape_projecting_payload_hydrates_only_the_split_and_pin() {
    let (_tmp, shard) = open_temp_shard().await;
    seed(&shard, 30).await;
    seed_scheduled(&shard).await;
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");
    let query = "SELECT id, current_attempt, payload FROM jobs WHERE tenant = $1 \
                 AND status_kind = $2 AND current_attempt > 1 AND priority = $3 ORDER BY id";
    let params = [utf8("-"), utf8("Scheduled"), int(99)];

    set_version(&shard, ENQUEUE_TIME_INDEX_VERSION).await;
    let baseline = pretty_format_batches(&collect(&engine, query, &params).await)
        .expect("format")
        .to_string();
    set_version(&shard, STATUS_ENQUEUE_TIME_INDEX_VERSION).await;
    let line = plan_line(&engine, query, &params).await;
    assert!(
        line.contains("path=JobPairs")
            && line.contains("attempt=retry")
            && line.contains("split=future"),
        "{line}"
    );
    let indexed = pretty_format_batches(&collect(&engine, query, &params).await)
        .expect("format")
        .to_string();
    assert_eq!(indexed, baseline);
    assert!(indexed.contains("retry-"), "{indexed}");
}

#[silo::test]
async fn clock_split_counts_take_the_index_path_without_record_reads() {
    let (_tmp, shard, metrics) = open_temp_shard_with_metrics().await;
    seed(&shard, 30).await;
    seed_scheduled(&shard).await;
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");
    let shard_name = shard.name().to_string();
    let counts = [
        ("status_kind = $2", "Waiting"),
        ("status_kind = $2 AND current_attempt = 1", "Scheduled"),
        ("status_kind = $2 AND current_attempt > 1", "Scheduled"),
    ];
    for (predicate, status) in counts {
        let count = format!("SELECT COUNT(*) FROM jobs WHERE tenant = $1 AND {predicate}");
        let listing = format!("SELECT id FROM jobs WHERE tenant = $1 AND {predicate}");
        let params = [utf8("-"), utf8(status)];

        set_version(&shard, ENQUEUE_TIME_INDEX_VERSION).await;
        let walked = ids(&engine, &listing, &params).await.len();
        assert!(walked > 0, "{listing}");

        set_version(&shard, STATUS_ENQUEUE_TIME_INDEX_VERSION).await;
        let line = plan_line(&engine, &count, &params).await;
        assert!(line.contains(LISTING_LABEL), "{count}: {line}");
        let lookups_before = metrics.query_point_lookups_value(&shard_name);
        let batches = collect(&engine, &count, &params).await;
        let counted: i64 = batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::Int64Array>()
                    .expect("count")
                    .values()
                    .to_vec()
            })
            .sum();
        assert_eq!(counted as usize, walked, "{count}");
        assert_eq!(
            metrics.query_point_lookups_value(&shard_name) - lookups_before,
            0.0,
            "{count}: no job or status records read"
        );
    }
}

#[silo::test]
async fn attempt_pin_beside_a_stored_kind_or_without_a_status_stays_a_residual() {
    let (_tmp, shard) = open_temp_shard().await;
    seed(&shard, 30).await;
    seed_scheduled(&shard).await;
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");
    // Only a Scheduled status carries `current_attempt`, so the pin beside a
    // terminal kind matches nothing; it must still be applied, not dropped.
    let shapes = [
        (
            "SELECT id FROM jobs WHERE tenant = $1 AND status_kind IN ('Running', 'Scheduled') AND current_attempt = 1 ORDER BY id",
            true,
        ),
        (
            "SELECT id FROM jobs WHERE tenant = $1 AND current_attempt = 1 AND priority = 99 ORDER BY id",
            true,
        ),
        (
            "SELECT id FROM jobs WHERE tenant = $1 AND status_kind = 'Failed' AND current_attempt = 1 ORDER BY id",
            false,
        ),
    ];
    for (query, expect_rows) in shapes {
        let params = [utf8("-")];
        set_version(&shard, ENQUEUE_TIME_INDEX_VERSION).await;
        let baseline = ids(&engine, query, &params).await;
        assert_eq!(!baseline.is_empty(), expect_rows, "{query}: {baseline:?}");

        set_version(&shard, STATUS_ENQUEUE_TIME_INDEX_VERSION).await;
        let text = explain_text(&engine, query, &params).await;
        assert!(
            text.contains("ListingIndex(") && text.contains("attempt=none"),
            "{query}:\n{text}"
        );
        assert!(
            text.contains("FilterExec") && text.contains("current_attempt"),
            "{query}: the pin must stay a residual filter:\n{text}"
        );
        assert_eq!(ids(&engine, query, &params).await, baseline, "{query}");
    }
}

#[silo::test]
async fn clock_split_scan_reads_within_the_rejected_key_budget() {
    let (_tmp, shard, metrics) = open_temp_shard_with_metrics().await;
    seed(&shard, 60).await;
    seed_scheduled(&shard).await;
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");
    let shard_name = shard.name().to_string();
    set_version(&shard, STATUS_ENQUEUE_TIME_INDEX_VERSION).await;
    let future = ids(
        &engine,
        "SELECT id FROM jobs WHERE tenant = $1 AND status_kind = $2",
        &[utf8("-"), utf8("Scheduled")],
    )
    .await
    .len();

    let (limit, offset) = (5usize, 3usize);
    let arms_before = metrics.query_listing_index_arms_value(&shard_name);
    let keys_before = metrics.query_scanned_keys_value(&shard_name);
    let rows = ids(
        &engine,
        &tab_query("status_kind = $2", false),
        &[
            utf8("-"),
            utf8("Waiting"),
            int(limit as i64),
            int(offset as i64),
        ],
    )
    .await;
    assert_eq!(rows.len(), limit);
    let arms = (metrics.query_listing_index_arms_value(&shard_name) - arms_before) as usize;
    let keys = metrics.query_scanned_keys_value(&shard_name) - keys_before;
    assert!(arms >= 1);
    let budget = offset + limit + future + arms * (offset + limit) + arms;
    assert!(
        keys <= budget as f64,
        "scanned {keys} keys, budget {budget} with {arms} arms"
    );
}

/// The counted value of a `SELECT COUNT(*)` query.
async fn count_of(engine: &ShardQueryEngine, query: &str, params: &[ScalarValue]) -> i64 {
    collect(engine, query, params)
        .await
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .expect("count")
                .values()
                .to_vec()
        })
        .sum()
}

fn counter_count_shapes() -> Vec<(&'static str, Vec<ScalarValue>)> {
    vec![
        ("status_kind = $2", vec![utf8("-"), utf8("Failed")]),
        ("status_kind = $2", vec![utf8("-"), utf8("Running")]),
        ("status_kind = $2", vec![utf8("-"), utf8("Succeeded")]),
        ("status_kind = $2", vec![utf8("-"), utf8("Cancelled")]),
        (
            "status_kind IN ($2, $3, $4)",
            vec![
                utf8("-"),
                utf8("Waiting"),
                utf8("Scheduled"),
                utf8("Running"),
            ],
        ),
        (
            "status_kind IN ($2, $3, $4)",
            vec![
                utf8("-"),
                utf8("Succeeded"),
                utf8("Failed"),
                utf8("Cancelled"),
            ],
        ),
    ]
}

#[silo::test]
async fn stored_kind_and_open_set_counts_come_from_counters_on_both_versions() {
    let (_tmp, shard) = open_temp_shard().await;
    seed(&shard, 60).await;
    seed_scheduled(&shard).await;
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");

    for (predicate, params) in counter_count_shapes() {
        let count = format!("SELECT COUNT(*) FROM jobs WHERE tenant = $1 AND {predicate}");
        let listing = format!("SELECT id FROM jobs WHERE tenant = $1 AND {predicate}");
        for version in [
            ENQUEUE_TIME_INDEX_VERSION,
            STATUS_ENQUEUE_TIME_INDEX_VERSION,
        ] {
            set_version(&shard, version).await;
            let walked = ids(&engine, &listing, &params).await.len() as i64;
            assert!(walked > 0, "{listing}");
            let line = plan_line(&engine, &count, &params).await;
            assert!(
                line.contains("path=CountFromCounters"),
                "v{version} {count}: {line}"
            );
            assert_eq!(
                count_of(&engine, &count, &params).await,
                walked,
                "v{version} {count}"
            );
        }
    }
}

#[silo::test]
async fn split_and_pinned_counts_are_not_served_from_counters() {
    let (_tmp, shard) = open_temp_shard().await;
    seed(&shard, 40).await;
    seed_scheduled(&shard).await;
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");
    let shapes = [
        ("status_kind = $2", vec![utf8("-"), utf8("Waiting")]),
        ("status_kind = $2", vec![utf8("-"), utf8("Scheduled")]),
        (
            "status_kind = $2 AND current_attempt = 1",
            vec![utf8("-"), utf8("Scheduled")],
        ),
        (
            "status_kind = $2 AND current_attempt > 1",
            vec![utf8("-"), utf8("Scheduled")],
        ),
        (
            "status_kind = $2 AND priority = $3",
            vec![utf8("-"), utf8("Failed"), int(5)],
        ),
        ("priority = $2", vec![utf8("-"), int(5)]),
        (
            "status_kind IN ($2, $3)",
            vec![utf8("-"), utf8("Waiting"), utf8("Running")],
        ),
    ];
    for (predicate, params) in shapes {
        let count = format!("SELECT COUNT(*) FROM jobs WHERE tenant = $1 AND {predicate}");
        let listing = format!("SELECT id FROM jobs WHERE tenant = $1 AND {predicate}");
        for version in [
            ENQUEUE_TIME_INDEX_VERSION,
            STATUS_ENQUEUE_TIME_INDEX_VERSION,
        ] {
            set_version(&shard, version).await;
            let line = plan_line(&engine, &count, &params).await;
            assert!(
                !line.contains("path=CountFromCounters"),
                "v{version} {count}: {line}"
            );
            let walked = ids(&engine, &listing, &params).await.len() as i64;
            assert_eq!(
                count_of(&engine, &count, &params).await,
                walked,
                "v{version} {count}"
            );
        }
    }
}

#[silo::test]
async fn counter_counts_need_counters_enabled_and_no_limit() {
    let (_tmp, shard, _metrics) =
        open_temp_shard_with_metrics_and_config(|cfg| cfg.count_from_status_counters = false).await;
    seed(&shard, 20).await;
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");
    for version in [
        ENQUEUE_TIME_INDEX_VERSION,
        STATUS_ENQUEUE_TIME_INDEX_VERSION,
    ] {
        set_version(&shard, version).await;
        for (predicate, params) in counter_count_shapes() {
            let count = format!("SELECT COUNT(*) FROM jobs WHERE tenant = $1 AND {predicate}");
            let line = plan_line(&engine, &count, &params).await;
            assert!(
                !line.contains("path=CountFromCounters"),
                "v{version} {count}: {line}"
            );
        }
    }

    let (_tmp, shard) = open_temp_shard().await;
    seed(&shard, 20).await;
    set_version(&shard, STATUS_ENQUEUE_TIME_INDEX_VERSION).await;
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");
    let limited =
        "SELECT COUNT(*) FROM (SELECT id FROM jobs WHERE tenant = $1 AND status_kind = $2 LIMIT 3)";
    let params = [utf8("-"), utf8("Failed")];
    let line = plan_line(&engine, limited, &params).await;
    assert!(!line.contains("path=CountFromCounters"), "{line}");
    assert_eq!(count_of(&engine, limited, &params).await, 3);
}

#[silo::test]
async fn scheduled_record_without_an_attempt_number_lists_as_a_first_attempt_on_both_versions() {
    let (_tmp, shard) = open_temp_shard().await;
    seed(&shard, 12).await;
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");

    // Rewrite one future-scheduled job's status record without its attempt
    // number; its index entry stays in the first-attempt segment.
    let id = "job-0004";
    let stored = shard
        .get_job_status("-", id)
        .await
        .expect("get_job_status")
        .expect("status exists");
    let mut without_attempt = silo::job::JobStatus::new(
        stored.kind,
        stored.changed_at_ms,
        stored.next_attempt_starts_after_ms,
        None,
    );
    without_attempt.enqueue_time_ms = stored.enqueue_time_ms;
    without_attempt.priority = stored.priority;
    shard
        .db()
        .put(
            silo::keys::job_status_key("-", id),
            silo::codec::encode_job_status(&without_attempt),
        )
        .await
        .expect("put status without attempt number");

    let query = "SELECT id FROM jobs WHERE tenant = $1 AND status_kind = $2 AND current_attempt = 1 ORDER BY enqueue_time_ms DESC, id ASC";
    let params = [utf8("-"), utf8("Scheduled")];
    set_version(&shard, ENQUEUE_TIME_INDEX_VERSION).await;
    let unindexed = ids(&engine, query, &params).await;
    set_version(&shard, STATUS_ENQUEUE_TIME_INDEX_VERSION).await;
    let indexed = ids(&engine, query, &params).await;
    assert!(indexed.contains(&id.to_string()), "{indexed:?}");
    assert_eq!(unindexed, indexed);
}

#[silo::test]
async fn conflicting_duplicate_predicates_stay_residual_under_the_listing_strategy() {
    let (_tmp, shard) = open_temp_shard().await;
    seed(&shard, 24).await;
    set_version(&shard, STATUS_ENQUEUE_TIME_INDEX_VERSION).await;
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");

    let shapes = [
        (
            "status_kind = $2 AND priority = $3 AND priority = $4",
            vec![utf8("-"), utf8("Failed"), int(5), int(50)],
        ),
        (
            "status_kind = $2 AND current_attempt = 1 AND current_attempt > 1",
            vec![utf8("-"), utf8("Scheduled")],
        ),
        (
            "tenant = $2 AND status_kind = $3",
            vec![utf8("-"), utf8("other"), utf8("Failed")],
        ),
    ];
    for (predicate, params) in shapes {
        let query = format!(
            "SELECT id FROM jobs WHERE tenant = $1 AND {predicate} ORDER BY enqueue_time_ms DESC, id ASC"
        );
        // The planner may fold the contradiction away before the scan; when
        // the listing strategy is planned, the losing predicate stays a
        // residual filter above it.
        let explain = explain_text(&engine, &query, &params).await;
        if explain.contains("ListingIndex(") {
            assert!(explain.contains("FilterExec"), "{query}: {explain}");
        }
        assert!(ids(&engine, &query, &params).await.is_empty(), "{query}");
        set_version(&shard, ENQUEUE_TIME_INDEX_VERSION).await;
        assert!(ids(&engine, &query, &params).await.is_empty(), "{query}");
        set_version(&shard, STATUS_ENQUEUE_TIME_INDEX_VERSION).await;
    }
}

#[silo::test]
async fn pinned_page_reads_exactly_its_limit_in_keys() {
    let (_tmp, shard, metrics) = open_temp_shard_with_metrics().await;
    let now = now_ms();
    for i in 0..30 {
        shard
            .enqueue(
                "-",
                Some(format!("f-{i:03}")),
                5,
                now - 60_000 - i as i64,
                None,
                msgpack_payload(&serde_json::json!({})),
                vec![],
                None,
                "default",
            )
            .await
            .expect("enqueue");
    }
    for task_id in dequeue_task_ids_until(&shard, "w", "default", 30).await {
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
    set_version(&shard, STATUS_ENQUEUE_TIME_INDEX_VERSION).await;
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");
    let shard_name = shard.name().to_string();

    for limit in [1_i64, 10, 16, 17] {
        let keys_before = metrics.query_scanned_keys_value(&shard_name);
        let rows = ids(
            &engine,
            &tab_query("status_kind = $2", true),
            &[utf8("-"), utf8("Failed"), int(5), int(limit), int(0)],
        )
        .await;
        assert_eq!(rows.len() as i64, limit);
        let keys = metrics.query_scanned_keys_value(&shard_name) - keys_before;
        assert_eq!(
            keys, limit as f64,
            "a pinned page of {limit} rows must read exactly {limit} keys"
        );
    }
}

#[silo::test]
async fn residual_filters_beside_the_listing_strategy_return_full_pages() {
    let (_tmp, shard) = open_temp_shard().await;
    seed(&shard, 60).await;
    seed_scheduled(&shard).await;
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");

    // A residual on a key-carried column (enqueue_time_ms) keeps the key-only
    // projection; residuals on task_group and current_attempt need their
    // columns and hydrate. Each excludes the newest rows the walk would
    // otherwise fill the page with.
    let cutoff = now_ms() - 70_000;
    let shapes: Vec<(String, Vec<ScalarValue>)> = vec![
        (
            "status_kind = $2 AND enqueue_time_ms < $3".to_string(),
            vec![utf8("-"), utf8("Failed"), int(cutoff)],
        ),
        (
            "status_kind IN ($2, $3) AND enqueue_time_ms < $4".to_string(),
            vec![utf8("-"), utf8("Failed"), utf8("Succeeded"), int(cutoff)],
        ),
        (
            "status_kind = $2 AND priority = $3 AND enqueue_time_ms < $4".to_string(),
            vec![utf8("-"), utf8("Failed"), int(5), int(cutoff)],
        ),
        (
            "status_kind = $2 AND task_group = $3".to_string(),
            vec![utf8("-"), utf8("Failed"), utf8("default")],
        ),
        (
            "status_kind = $2 AND current_attempt = 1".to_string(),
            vec![utf8("-"), utf8("Failed")],
        ),
    ];
    for (predicate, params) in &shapes {
        for (limit, offset) in [(5_i64, 0_i64), (5, 5), (100, 0)] {
            let query = format!(
                "SELECT id FROM jobs WHERE tenant = $1 AND {predicate} ORDER BY enqueue_time_ms DESC, id ASC LIMIT {limit} OFFSET {offset}"
            );
            set_version(&shard, ENQUEUE_TIME_INDEX_VERSION).await;
            let unindexed = ids(&engine, &query, params).await;
            set_version(&shard, STATUS_ENQUEUE_TIME_INDEX_VERSION).await;
            let indexed = ids(&engine, &query, params).await;
            let explain = explain_text(&engine, &query, params).await;
            assert_eq!(indexed, unindexed, "{query}\n{explain}");
        }
    }
    // Paging the first shape by fives on version 2 reassembles its full
    // residual-filtered list, which excludes rows and spans several pages.
    set_version(&shard, STATUS_ENQUEUE_TIME_INDEX_VERSION).await;
    let (predicate, params) = &shapes[0];
    let listing = |limit: usize, offset: usize| {
        format!(
            "SELECT id FROM jobs WHERE tenant = $1 AND {predicate} ORDER BY enqueue_time_ms DESC, id ASC LIMIT {limit} OFFSET {offset}"
        )
    };
    let all = ids(&engine, &listing(100, 0), params).await;
    let unfiltered = ids(
        &engine,
        "SELECT id FROM jobs WHERE tenant = $1 AND status_kind = $2 ORDER BY enqueue_time_ms DESC, id ASC LIMIT 100",
        &params[..2],
    )
    .await;
    assert!(all.len() > 5 && all.len() < unfiltered.len(), "{all:?}");
    let mut paged = Vec::new();
    for offset in (0..all.len()).step_by(5) {
        paged.extend(ids(&engine, &listing(5, offset), params).await);
    }
    assert_eq!(paged, all);
    let explain = explain_text(&engine, &listing(5, 5), params).await;
    assert!(explain.contains(LISTING_LABEL), "{explain}");
    assert!(explain.contains("FilterExec"), "{explain}");
}

/// Enqueue `count` first attempts a day out, a millisecond apart, so they
/// fill the future side of the split and sort ahead of every due job.
async fn seed_future(shard: &JobStoreShard, prefix: &str, count: usize) {
    let start = now_ms() + 86_400_000;
    enqueue_first_attempts(shard, prefix, count, |i| start + i as i64).await;
}

/// Enqueue `count` first attempts with ids `{prefix}-{i:05}`, spread over
/// the four priorities, starting at `start_at(i)`.
async fn enqueue_first_attempts(
    shard: &JobStoreShard,
    prefix: &str,
    count: usize,
    start_at: impl Fn(usize) -> i64,
) {
    use futures::StreamExt;
    futures::stream::iter((0..count).map(|i| {
        let start = start_at(i);
        async move {
            shard
                .enqueue(
                    "-",
                    Some(format!("{prefix}-{i:05}")),
                    PRIORITIES[i % PRIORITIES.len()],
                    start,
                    None,
                    msgpack_payload(&serde_json::json!({ "i": i })),
                    vec![],
                    None,
                    "default",
                )
                .await
                .expect("enqueue");
        }
    }))
    .buffer_unordered(32)
    .collect::<Vec<()>>()
    .await;
}

/// Enqueue `count` first attempts due now, enqueued between the future jobs
/// and the retries `seed_scheduled` writes, so they sort ahead of the retries.
async fn seed_due(shard: &JobStoreShard, prefix: &str, count: usize) {
    let start = now_ms() - 10_000;
    enqueue_first_attempts(shard, prefix, count, |i| start - i as i64).await;
}

fn assert_unique(rows: &[String]) {
    let mut seen = std::collections::HashSet::new();
    for id in rows {
        assert!(seen.insert(id), "{id} listed twice in {rows:?}");
    }
}

/// The env this guards: a million first attempts scheduled years out and a
/// handful due. Below version 4 the walk reads every future key before the
/// first due one; at version 4 it reads the first attempts enqueued at or
/// before now and the moved-start list's later ones.
#[silo::test]
async fn waiting_listing_behind_thousands_of_future_jobs_reads_the_due_side() {
    let (_tmp, shard, metrics) = open_temp_shard_with_metrics().await;
    seed_scheduled(&shard).await;
    let future = 6000usize;
    seed_future(&shard, "future", future).await;
    // Expedited first attempts are due but keep their future enqueue time,
    // so they come from the moved-start list: the newest sorts ahead of
    // every future row and the other sits among them.
    shard
        .expedite_job("-", "future-05999")
        .await
        .expect("expedite");
    shard
        .expedite_job("-", "future-03000")
        .await
        .expect("expedite");
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");
    let shard_name = shard.name().to_string();

    for priority in [None, Some(0i64), Some(5)] {
        let query = tab_query("status_kind = $2", priority.is_some());
        let mut params = vec![utf8("-"), utf8("Waiting")];
        if let Some(p) = priority {
            params.push(int(p));
        }
        params.push(int(100));
        params.push(int(0));
        let rows = assert_same_as_version_1(&shard, &engine, &query, &params).await;
        assert_unique(&rows);
        if priority.is_none() {
            for id in ["future-05999", "future-03000", "waiting-00", "retry-00"] {
                assert!(rows.contains(&id.to_string()), "{id} missing from {rows:?}");
            }
            assert_eq!(rows.first().map(String::as_str), Some("future-05999"));
        }

        // Without the moved-start list the walk reads past every future
        // first attempt at the listed priorities.
        set_version(&shard, METADATA_ENQUEUE_TIME_INDEX_VERSION).await;
        let keys_before = metrics.query_scanned_keys_value(&shard_name);
        assert_eq!(ids(&engine, &query, &params).await, rows);
        let walked = metrics.query_scanned_keys_value(&shard_name) - keys_before;
        let behind = if priority.is_some() {
            future / 4
        } else {
            future
        };
        assert!(
            walked >= behind as f64,
            "{params:?}: version 3 scanned only {walked} keys behind {behind} future jobs"
        );

        set_version(&shard, MOVED_START_LIST_VERSION).await;
        let keys_before = metrics.query_scanned_keys_value(&shard_name);
        assert_eq!(ids(&engine, &query, &params).await, rows);
        let keys = metrics.query_scanned_keys_value(&shard_name) - keys_before;
        assert!(
            keys < 64.0,
            "{params:?}: scanned {keys} keys behind {future} future jobs"
        );
    }

    // Paging across the moved-start rows has no gaps or duplicates.
    let query = tab_query("status_kind = $2", false);
    let all = ids(
        &engine,
        &query,
        &[utf8("-"), utf8("Waiting"), int(100), int(0)],
    )
    .await;
    let mut paged = Vec::new();
    for offset in (0..all.len()).step_by(3) {
        paged.extend(
            ids(
                &engine,
                &query,
                &[utf8("-"), utf8("Waiting"), int(3), int(offset as i64)],
            )
            .await,
        );
    }
    assert_eq!(paged, all);

    // The capped count the IDE runs, and the uncapped one.
    for count in [
        "SELECT COUNT(*) FROM (SELECT id FROM jobs WHERE tenant = $1 AND status_kind = $2 LIMIT 10000)",
        "SELECT COUNT(*) FROM jobs WHERE tenant = $1 AND status_kind = $2",
    ] {
        let keys_before = metrics.query_scanned_keys_value(&shard_name);
        let counted = count_of(&engine, count, &[utf8("-"), utf8("Waiting")]).await;
        let keys = metrics.query_scanned_keys_value(&shard_name) - keys_before;
        assert_eq!(counted as usize, all.len(), "{count}");
        assert!(keys < 64.0, "{count}: scanned {keys} keys");
    }

    // A projection of job-record columns hydrates the same rows.
    let hydrated = "SELECT id, current_attempt, payload FROM jobs WHERE tenant = $1 AND status_kind = $2 ORDER BY id";
    let params = [utf8("-"), utf8("Waiting")];
    set_version(&shard, ENQUEUE_TIME_INDEX_VERSION).await;
    let baseline = pretty_format_batches(&collect(&engine, hydrated, &params).await)
        .expect("format")
        .to_string();
    for version in [STATUS_ENQUEUE_TIME_INDEX_VERSION, MOVED_START_LIST_VERSION] {
        set_version(&shard, version).await;
        let line = plan_line(&engine, hydrated, &params).await;
        assert!(
            line.contains("path=JobPairs") && line.contains("split=waiting"),
            "{line}"
        );
        let keys_before = metrics.query_scanned_keys_value(&shard_name);
        let indexed = pretty_format_batches(&collect(&engine, hydrated, &params).await)
            .expect("format")
            .to_string();
        let keys = metrics.query_scanned_keys_value(&shard_name) - keys_before;
        assert_eq!(indexed, baseline, "version {version}");
        if version == MOVED_START_LIST_VERSION {
            assert!(keys < 64.0, "{hydrated}: scanned {keys} keys");
        }
    }
}

/// The mirror case: a due backlog behind the few future jobs. At version 4
/// the Scheduled listing reads only the first attempts enqueued after now
/// (and the moved-start list's earlier ones), never the backlog.
#[silo::test]
async fn scheduled_listing_behind_thousands_of_due_jobs_reads_the_future_side() {
    let (_tmp, shard, metrics) = open_temp_shard_with_metrics().await;
    seed_scheduled(&shard).await;
    let due = 6000usize;
    seed_due(&shard, "due", due).await;
    seed_future(&shard, "future", 3).await;
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");
    let shard_name = shard.name().to_string();

    for predicate in ["status_kind = $2", "status_kind IN ($2)"] {
        let query = tab_query(predicate, false);
        let params = [utf8("-"), utf8("Scheduled"), int(100), int(0)];
        let rows = assert_same_as_version_1(&shard, &engine, &query, &params).await;
        assert_unique(&rows);
        assert_eq!(rows.len(), 3 + 6, "{rows:?}");

        // The listing stops at its limit, so without the moved-start list it
        // reads the backlog only when the limit outlasts the future jobs.
        set_version(&shard, METADATA_ENQUEUE_TIME_INDEX_VERSION).await;
        let keys_before = metrics.query_scanned_keys_value(&shard_name);
        assert_eq!(ids(&engine, &query, &params).await, rows);
        let walked = metrics.query_scanned_keys_value(&shard_name) - keys_before;
        assert!(walked >= due as f64, "version 3 scanned only {walked} keys");

        set_version(&shard, MOVED_START_LIST_VERSION).await;
        let keys_before = metrics.query_scanned_keys_value(&shard_name);
        assert_eq!(ids(&engine, &query, &params).await, rows);
        let keys = metrics.query_scanned_keys_value(&shard_name) - keys_before;
        assert!(
            keys < 64.0,
            "{query}: scanned {keys} keys behind {due} due jobs"
        );
    }

    let hydrated =
        "SELECT id, current_attempt FROM jobs WHERE tenant = $1 AND status_kind = $2 ORDER BY id";
    let params = [utf8("-"), utf8("Scheduled")];
    set_version(&shard, ENQUEUE_TIME_INDEX_VERSION).await;
    let baseline = pretty_format_batches(&collect(&engine, hydrated, &params).await)
        .expect("format")
        .to_string();
    for version in [STATUS_ENQUEUE_TIME_INDEX_VERSION, MOVED_START_LIST_VERSION] {
        set_version(&shard, version).await;
        let keys_before = metrics.query_scanned_keys_value(&shard_name);
        let indexed = pretty_format_batches(&collect(&engine, hydrated, &params).await)
            .expect("format")
            .to_string();
        let keys = metrics.query_scanned_keys_value(&shard_name) - keys_before;
        assert_eq!(indexed, baseline, "version {version}");
        if version == MOVED_START_LIST_VERSION {
            assert!(keys < 64.0, "{hydrated}: scanned {keys} keys");
        }
    }
}

/// The shapes a random-history listing is compared on: each tab with and
/// without a priority pin, a first-attempt pin, a mixed list, and paging.
fn random_history_shapes() -> Vec<(String, Vec<ScalarValue>)> {
    let mut shapes = Vec::new();
    for status in ["Waiting", "Scheduled"] {
        shapes.push((
            tab_query("status_kind = $2", false),
            vec![utf8("-"), utf8(status), int(1_000), int(0)],
        ));
        shapes.push((
            tab_query("status_kind = $2", false),
            vec![utf8("-"), utf8(status), int(7), int(5)],
        ));
        for p in [0i64, 50] {
            shapes.push((
                tab_query("status_kind = $2", true),
                vec![utf8("-"), utf8(status), int(p), int(1_000), int(0)],
            ));
        }
        shapes.push((
            tab_query("status_kind = $2 AND current_attempt = 1", false),
            vec![utf8("-"), utf8(status), int(1_000), int(0)],
        ));
    }
    shapes.push((
        tab_query("status_kind IN ($2, $3)", false)
            .replace("LIMIT $3 OFFSET $4", "LIMIT $4 OFFSET $5"),
        vec![
            utf8("-"),
            utf8("Waiting"),
            utf8("Running"),
            int(1_000),
            int(0),
        ],
    ));
    shapes
}

/// Random enqueues, expedites, attempts, cancels, restarts, and deletes:
/// after each round the moved-start list matches the statuses, and every
/// Waiting and Scheduled listing, count, and hydrated projection at version
/// 4 is exactly the version-1 answer. Every start time is an hour or more
/// from now, or already past, so no job crosses the clock between the
/// compared queries.
#[silo::test]
async fn random_histories_list_the_same_rows_at_version_4_as_at_version_1() {
    use rand::{Rng, SeedableRng};
    let (_tmp, shard) = open_temp_shard().await;
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");
    let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(0x00C0_FFEE);
    let mut made: Vec<String> = Vec::new();
    let mut enqueued = 0usize;
    let error = AttemptOutcome::Error {
        error_code: "E".to_string(),
        error: vec![],
    };
    let retry = silo::retry::RetryPolicy {
        retry_count: 2,
        initial_interval_ms: 0,
        max_interval_ms: 1,
        randomize_interval: false,
        backoff_factor: 1.0,
    };

    for round in 0..6 {
        for _ in 0..60 {
            let now = now_ms();
            let pick = |rng: &mut rand_chacha::ChaCha8Rng| {
                (!made.is_empty()).then(|| made[rng.random_range(0..made.len())].clone())
            };
            match rng.random_range(0..10) {
                0..=3 => {
                    let id = format!("job-{enqueued:04}");
                    enqueued += 1;
                    let start = match rng.random_range(0..4) {
                        0 => now + rng.random_range(1..2_000) * 3_600_000,
                        1 => now - rng.random_range(1..1_000) * 1_000,
                        2 => 0,
                        _ => now,
                    };
                    shard
                        .enqueue(
                            "-",
                            Some(id.clone()),
                            PRIORITIES[rng.random_range(0..PRIORITIES.len())],
                            start,
                            rng.random_bool(0.4).then(|| retry.clone()),
                            msgpack_payload(&serde_json::json!({ "id": id })),
                            vec![],
                            None,
                            "default",
                        )
                        .await
                        .expect("enqueue");
                    made.push(id);
                }
                4 | 5 => {
                    if let Some(id) = pick(&mut rng) {
                        let _ = shard.expedite_job("-", &id).await;
                    }
                }
                6 => {
                    let tasks = shard
                        .dequeue("worker", "default", rng.random_range(1..6))
                        .await
                        .expect("dequeue")
                        .tasks;
                    for task in tasks {
                        // Some attempts stay leased, so Running is populated.
                        let outcome = match rng.random_range(0..3) {
                            0 => continue,
                            1 => AttemptOutcome::Success { result: vec![] },
                            _ => error.clone(),
                        };
                        shard
                            .report_attempt_outcome(task.attempt().task_id(), outcome)
                            .await
                            .expect("report");
                    }
                }
                7 => {
                    if let Some(id) = pick(&mut rng) {
                        let _ = shard.cancel_job("-", &id).await;
                    }
                }
                8 => {
                    if let Some(id) = pick(&mut rng) {
                        let _ = shard.restart_job("-", &id).await;
                    }
                }
                _ => {
                    if let Some(id) = pick(&mut rng)
                        && shard.delete_job("-", &id).await.is_ok()
                    {
                        made.retain(|other| other != &id);
                    }
                }
            }
        }

        let listed = assert_moved_start_list_consistent(&shard, "-").await;
        for (query, params) in random_history_shapes() {
            let rows = assert_same_as_version_1(&shard, &engine, &query, &params).await;
            assert_unique(&rows);
        }
        for (status, count) in [
            (
                "Waiting",
                "SELECT COUNT(*) FROM jobs WHERE tenant = $1 AND status_kind = $2",
            ),
            (
                "Scheduled",
                "SELECT COUNT(*) FROM (SELECT id FROM jobs WHERE tenant = $1 AND status_kind = $2 LIMIT 10000)",
            ),
        ] {
            let params = [utf8("-"), utf8(status)];
            set_version(&shard, ENQUEUE_TIME_INDEX_VERSION).await;
            let baseline = count_of(&engine, count, &params).await;
            set_version(&shard, MOVED_START_LIST_VERSION).await;
            assert_eq!(
                count_of(&engine, count, &params).await,
                baseline,
                "{count} {status}"
            );
        }
        for status in ["Waiting", "Scheduled"] {
            let hydrated = "SELECT id, current_attempt, status_kind FROM jobs \
                            WHERE tenant = $1 AND status_kind = $2 ORDER BY id";
            let params = [utf8("-"), utf8(status)];
            set_version(&shard, ENQUEUE_TIME_INDEX_VERSION).await;
            let baseline = pretty_format_batches(&collect(&engine, hydrated, &params).await)
                .expect("format")
                .to_string();
            set_version(&shard, MOVED_START_LIST_VERSION).await;
            let line = plan_line(&engine, hydrated, &params).await;
            assert!(line.contains("path=JobPairs"), "{line}");
            let indexed = pretty_format_batches(&collect(&engine, hydrated, &params).await)
                .expect("format")
                .to_string();
            assert_eq!(indexed, baseline, "round {round} {status} with {listed:?}");
        }
    }
    assert!(
        !assert_moved_start_list_consistent(&shard, "-")
            .await
            .is_empty(),
        "the history should leave expedited first attempts listed"
    );
}

/// A rate limiter that always reports over-limit, so every `CheckRateLimit`
/// task is rescheduled with backoff.
struct AlwaysOverLimit;

#[async_trait::async_trait]
impl silo::gubernator::RateLimitClient for AlwaysOverLimit {
    async fn check_rate_limit(
        &self,
        _name: &str,
        _unique_key: &str,
        _hits: i64,
        limit: i64,
        duration_ms: i64,
        _algorithm: silo::pb::gubernator::Algorithm,
        _behavior: i32,
    ) -> Result<silo::gubernator::RateLimitResult, silo::gubernator::GubernatorError> {
        Ok(silo::gubernator::RateLimitResult {
            under_limit: false,
            limit,
            remaining: 0,
            reset_time_ms: now_ms() + duration_ms,
            error: None,
        })
    }

    async fn health_check(&self) -> Result<(String, i32), silo::gubernator::GubernatorError> {
        Ok(("ok".to_string(), 1))
    }
}

/// A first attempt parked by a rate limit is enqueued in the past but next
/// runs in the future: at version 4 the Scheduled tab finds it on the
/// moved-start list, behind a due backlog it never reads, and the Waiting
/// tab leaves it out.
#[silo::test]
async fn rate_limited_first_attempt_lists_as_scheduled_from_the_moved_start_list() {
    let (_tmp, shard) =
        open_temp_shard_with_rate_limiter(std::sync::Arc::new(AlwaysOverLimit)).await;
    let now = now_ms();
    let rate_limit = silo::job::GubernatorRateLimit {
        name: "api".to_string(),
        unique_key: "listing".to_string(),
        limit: 1,
        duration_ms: 3_600_000,
        hits: 1,
        algorithm: silo::job::GubernatorAlgorithm::TokenBucket,
        behavior: 0,
        retry_policy: silo::job::RateLimitRetryPolicy {
            initial_backoff_ms: 3_600_000,
            max_backoff_ms: 3_600_000,
            backoff_multiplier: 1.0,
            max_retries: 10,
        },
    };
    shard
        .enqueue(
            "-",
            Some("limited".to_string()),
            PRIORITIES[1],
            now - 1_000,
            None,
            msgpack_payload(&serde_json::json!({})),
            vec![silo::job::Limit::RateLimit(rate_limit)],
            None,
            "default",
        )
        .await
        .expect("enqueue limited");
    let tasks = shard
        .dequeue("worker", "default", 1)
        .await
        .expect("dequeue")
        .tasks;
    assert!(tasks.is_empty(), "an over-limit job must not lease");
    poll_until(
        || async { moved_start_entries(shard.db(), "-").await },
        |entries| !entries.is_empty(),
        5_000,
    )
    .await;
    // A due backlog enqueued before the parked job, so the walk from the
    // newest enqueue time passes the parked job before the backlog.
    let backlog = 600usize;
    enqueue_first_attempts(&shard, "due", backlog, |i| now - 10_000 - i as i64).await;
    assert_moved_start_list_consistent(&shard, "-").await;

    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");
    for (status, expected_in) in [("Scheduled", true), ("Waiting", false)] {
        let query = tab_query("status_kind = $2", false);
        let params = [utf8("-"), utf8(status), int(1_000), int(0)];
        let rows = assert_same_as_version_1(&shard, &engine, &query, &params).await;
        assert_eq!(
            rows.contains(&"limited".to_string()),
            expected_in,
            "{status}: {rows:?}"
        );
    }
    set_version(&shard, MOVED_START_LIST_VERSION).await;
    let query = tab_query("status_kind = $2", false);
    let params = [utf8("-"), utf8("Scheduled"), int(1_000), int(0)];
    assert_eq!(ids(&engine, &query, &params).await, ["limited"]);
}
