//! An `id > x` / `id >= x` predicate beside a tenant-scoped metadata exact
//! filter starts the metadata index walk at the bound. A value's entries sort
//! by job id, so a caller paging `ORDER BY id LIMIT n` with the last id it saw
//! reads each entry once over the whole walk, instead of rereading every entry
//! before its cursor on every page.

mod test_helpers;

use std::sync::Arc;

use datafusion::arrow::array::{Array, StringArray};
use datafusion::logical_expr::TableProviderFilterPushDown;
use silo::job_store_shard::{JobStoreShard, METADATA_ENQUEUE_TIME_INDEX_VERSION};
use silo::query::{
    IdLowerBound, JobsScanStrategy, ShardQueryEngine, classify_jobs_filters,
    parse_jobs_scan_strategy,
};
use test_helpers::*;

const QUEUE: &str = "array_contains(element_at(metadata, 'queue'), 'target')";

/// Seed `count` jobs, every third one in another queue.
async fn seed(shard: &JobStoreShard, count: usize) {
    let now = now_ms();
    for i in 0..count {
        let queue = if i % 3 == 0 { "other" } else { "target" };
        shard
            .enqueue(
                "-",
                Some(format!("job-{i:04}")),
                10u8,
                now,
                None,
                msgpack_payload(&serde_json::json!({})),
                vec![],
                Some(vec![("queue".to_string(), queue.to_string())]),
                "default",
            )
            .await
            .expect("enqueue");
    }
}

async fn ids(engine: &ShardQueryEngine, query: &str) -> Vec<String> {
    let batches = engine
        .sql(query)
        .await
        .expect("sql")
        .collect()
        .await
        .expect("collect");
    let mut out = Vec::new();
    for batch in &batches {
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("id column");
        for i in 0..col.len() {
            out.push(col.value(i).to_string());
        }
    }
    out
}

async fn explain(engine: &ShardQueryEngine, query: &str) -> String {
    engine.explain(query).await.expect("explain")
}

fn plan_line(explain: &str) -> String {
    explain
        .lines()
        .find(|l| l.contains("SiloExecutionPlan:"))
        .unwrap_or_else(|| panic!("no SiloExecutionPlan line in EXPLAIN:\n{explain}"))
        .trim()
        .to_string()
}

async fn strategy_for(engine: &ShardQueryEngine, query: &str) -> JobsScanStrategy {
    let plan = engine.get_physical_plan(query).await.expect("plan");
    let exprs = ShardQueryEngine::extract_pushed_filter_exprs(&plan).expect("filter exprs");
    parse_jobs_scan_strategy(&exprs)
}

async fn classifications_for(
    engine: &ShardQueryEngine,
    query: &str,
) -> Vec<(String, TableProviderFilterPushDown)> {
    let plan = engine.get_physical_plan(query).await.expect("plan");
    let exprs = ShardQueryEngine::extract_pushed_filter_exprs(&plan).expect("filter exprs");
    let refs: Vec<&datafusion::prelude::Expr> = exprs.iter().collect();
    let classes = classify_jobs_filters(&refs);
    exprs.iter().map(|e| format!("{e}")).zip(classes).collect()
}

fn target_ids(count: usize) -> Vec<String> {
    (0..count)
        .filter(|i| i % 3 != 0)
        .map(|i| format!("job-{i:04}"))
        .collect()
}

#[silo::test]
async fn an_id_lower_bound_rides_on_the_metadata_exact_strategy() {
    let (_tmp, shard) = open_temp_shard().await;
    seed(&shard, 10).await;
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");

    for (predicate, inclusive) in [("id > 'job-0004'", false), ("id >= 'job-0004'", true)] {
        let query = format!("SELECT id FROM jobs WHERE tenant = '-' AND {QUEUE} AND {predicate}");
        assert_eq!(
            strategy_for(&engine, &query).await,
            JobsScanStrategy::MetadataExact {
                tenant: Some("-".to_string()),
                key: "queue".to_string(),
                value: "target".to_string(),
                id_lower: Some(IdLowerBound {
                    id: "job-0004".to_string(),
                    inclusive,
                }),
            }
        );
        let classes = classifications_for(&engine, &query).await;
        assert!(
            classes
                .iter()
                .all(|(_, class)| *class == TableProviderFilterPushDown::Exact),
            "{classes:?}"
        );
    }

    // The literal on the left reads as the same bound.
    let query = format!("SELECT id FROM jobs WHERE tenant = '-' AND {QUEUE} AND 'job-0004' < id");
    assert!(matches!(
        strategy_for(&engine, &query).await,
        JobsScanStrategy::MetadataExact { id_lower: Some(IdLowerBound { ref id, inclusive: false }), .. } if id == "job-0004"
    ));

    // Two bounds keep the tighter one; the looser stays a re-applied filter.
    let query = format!(
        "SELECT id FROM jobs WHERE tenant = '-' AND {QUEUE} AND id > 'job-0002' AND id >= 'job-0005'"
    );
    assert!(matches!(
        strategy_for(&engine, &query).await,
        JobsScanStrategy::MetadataExact { id_lower: Some(IdLowerBound { ref id, inclusive: true }), .. } if id == "job-0005"
    ));
    // DataFusion may fold the looser bound away; when it is pushed, it stays
    // a re-applied filter.
    let classes = classifications_for(&engine, &query).await;
    for (text, class) in &classes {
        if text.contains("job-0002") {
            assert_eq!(*class, TableProviderFilterPushDown::Inexact, "{classes:?}");
        }
    }
    assert_eq!(
        ids(&engine, &query).await,
        vec!["job-0005", "job-0007", "job-0008"]
    );

    // Without a tenant the walk covers every job, so the bound is a post-filter.
    let query = format!("SELECT id FROM jobs WHERE {QUEUE} AND id > 'job-0004'");
    let classes = classifications_for(&engine, &query).await;
    let bound = classes
        .iter()
        .find(|(text, _)| text.contains("job-0004"))
        .expect("bound pushed");
    assert_eq!(bound.1, TableProviderFilterPushDown::Inexact);

    // An upper bound is not a seek.
    let query = format!("SELECT id FROM jobs WHERE tenant = '-' AND {QUEUE} AND id < 'job-0004'");
    assert!(matches!(
        strategy_for(&engine, &query).await,
        JobsScanStrategy::MetadataExact { id_lower: None, .. }
    ));
}

#[silo::test]
async fn bounded_metadata_scans_return_the_same_rows_on_every_path() {
    let (_tmp, shard) = open_temp_shard().await;
    seed(&shard, 60).await;
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");
    let all = target_ids(60);

    for version in [0, METADATA_ENQUEUE_TIME_INDEX_VERSION] {
        shard
            .set_listing_index_version(version)
            .await
            .expect("set version");
        for (bound, op) in [
            ("job-0020", ">"),
            ("job-0020", ">="),
            ("job-0021", ">"),
            ("job-0021", ">="),
            ("", ">"),
            ("job-00205", ">"),
            ("job-9999", ">"),
        ] {
            let query = format!(
                "SELECT id FROM jobs WHERE tenant = '-' AND {QUEUE} AND id {op} '{bound}' ORDER BY id"
            );
            let expected: Vec<String> = all
                .iter()
                .filter(|id| {
                    if op == ">" {
                        id.as_str() > bound
                    } else {
                        id.as_str() >= bound
                    }
                })
                .cloned()
                .collect();
            assert_eq!(
                ids(&engine, &query).await,
                expected,
                "version {version}: {query}"
            );
            // Status predicates stay re-applied beside the bound.
            let pending = format!(
                "SELECT id FROM jobs WHERE tenant = '-' AND {QUEUE} AND id {op} '{bound}' AND status_kind IN ('Waiting','Scheduled','Running') ORDER BY id"
            );
            assert_eq!(ids(&engine, &pending).await, expected, "{pending}");
        }
    }
}

#[silo::test]
async fn keyset_pages_take_the_index_path_without_sorting() {
    let (_tmp, shard) = open_temp_shard().await;
    seed(&shard, 30).await;
    shard
        .set_listing_index_version(METADATA_ENQUEUE_TIME_INDEX_VERSION)
        .await
        .expect("set version");
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");

    for query in [
        format!("SELECT id FROM jobs WHERE tenant = '-' AND {QUEUE} ORDER BY id LIMIT 5"),
        format!(
            "SELECT id FROM jobs WHERE tenant = '-' AND {QUEUE} AND id > 'job-0010' ORDER BY id LIMIT 5"
        ),
    ] {
        let text = explain(&engine, &query).await;
        let line = plan_line(&text);
        assert!(line.contains("path=MetadataIndex"), "{text}");
        assert!(!line.contains("residual="), "{text}");
        assert!(line.contains("limit=Some(5)"), "{text}");
        assert!(
            !text.contains("SortExec"),
            "the index order serves ORDER BY id: {text}"
        );
    }
    let query = format!(
        "SELECT id FROM jobs WHERE tenant = '-' AND {QUEUE} AND id > 'job-0010' ORDER BY id LIMIT 5"
    );
    assert!(
        plan_line(&explain(&engine, &query).await).contains("id>\"job-0010\""),
        "EXPLAIN names the bound"
    );
    assert_eq!(
        ids(&engine, &query).await,
        vec!["job-0011", "job-0013", "job-0014", "job-0016", "job-0017"]
    );

    // A prefix range spans several values, so its ids are not ordered and
    // ORDER BY id keeps its sort.
    let query = "SELECT id FROM jobs WHERE tenant = '-' AND starts_with(array_any_value(element_at(metadata, 'queue')), 'tar') ORDER BY id LIMIT 5";
    assert!(explain(&engine, query).await.contains("SortExec"));
}

#[silo::test]
async fn a_keyset_walk_reads_each_entry_once() {
    let (_tmp, shard, metrics) = open_temp_shard_with_metrics().await;
    seed(&shard, 600).await;
    shard
        .set_listing_index_version(METADATA_ENQUEUE_TIME_INDEX_VERSION)
        .await
        .expect("set version");
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");
    let page = 50usize;
    let expected = target_ids(600);
    assert_eq!(expected.len(), 400);

    // Keyset: resume after the last id seen.
    let before = metrics.query_scanned_keys_value(shard.name());
    let mut seen: Vec<String> = Vec::new();
    let mut pages = 0usize;
    loop {
        let bound = seen
            .last()
            .map(|id| format!(" AND id > '{id}'"))
            .unwrap_or_default();
        let rows = ids(
            &engine,
            &format!(
                "SELECT id FROM jobs WHERE tenant = '-' AND {QUEUE}{bound} ORDER BY id LIMIT {page}"
            ),
        )
        .await;
        pages += 1;
        let done = rows.len() < page;
        seen.extend(rows);
        if done {
            break;
        }
    }
    let keyset_scanned = metrics.query_scanned_keys_value(shard.name()) - before;
    assert_eq!(seen, expected);
    // Each page reads its rows plus the cursor's own entry, which the
    // exclusive bound skips.
    assert!(
        keyset_scanned <= (expected.len() + pages) as f64,
        "keyset walk scanned {keyset_scanned} keys over {pages} pages for {} entries",
        expected.len()
    );

    // The same walk with the bound as a post-filter rereads every earlier entry.
    let before = metrics.query_scanned_keys_value(shard.name());
    let mut seen: Vec<String> = Vec::new();
    loop {
        let bound = seen
            .last()
            .map(|id| format!(" AND lower(id) > '{id}'"))
            .unwrap_or_default();
        let rows = ids(
            &engine,
            &format!(
                "SELECT id FROM jobs WHERE tenant = '-' AND {QUEUE}{bound} ORDER BY id LIMIT {page}"
            ),
        )
        .await;
        let done = rows.len() < page;
        seen.extend(rows);
        if done {
            break;
        }
    }
    let restart_scanned = metrics.query_scanned_keys_value(shard.name()) - before;
    assert_eq!(seen, expected);
    assert!(
        restart_scanned >= 4.0 * keyset_scanned,
        "restarting scans read {restart_scanned} keys, keyset {keyset_scanned}"
    );
}

/// Gadget's bulk-cancel drain binds the tenant, value, cursor, and page size as
/// positional parameters. Bound values must plan the same seek as literals.
#[silo::test]
async fn positional_parameters_plan_the_same_seek() {
    use datafusion::common::ScalarValue;
    let (_tmp, shard, metrics) = open_temp_shard_with_metrics().await;
    seed(&shard, 300).await;
    shard
        .set_listing_index_version(METADATA_ENQUEUE_TIME_INDEX_VERSION)
        .await
        .expect("set version");
    let engine = ShardQueryEngine::new(Arc::clone(&shard), "jobs").expect("engine");
    let query = "SELECT id FROM jobs WHERE tenant = $1 AND array_contains(element_at(metadata, 'queue'), $2) AND id > $3 ORDER BY id LIMIT $4";

    let before = metrics.query_scanned_keys_value(shard.name());
    let batches = engine
        .sql(query)
        .await
        .expect("sql")
        .with_param_values(vec![
            ScalarValue::from("-"),
            ScalarValue::from("target"),
            ScalarValue::from("job-0250"),
            ScalarValue::Int64(Some(10)),
        ])
        .expect("bind params")
        .collect()
        .await
        .expect("collect");
    let scanned = metrics.query_scanned_keys_value(shard.name()) - before;
    let mut got = Vec::new();
    for batch in &batches {
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("id column");
        for i in 0..col.len() {
            got.push(col.value(i).to_string());
        }
    }
    let expected: Vec<String> = target_ids(300)
        .into_iter()
        .filter(|id| id.as_str() > "job-0250")
        .take(10)
        .collect();
    assert_eq!(got, expected);
    assert!(
        scanned <= 11.0,
        "a bound page of 10 scanned {scanned} keys; it must seek to the cursor"
    );
}
