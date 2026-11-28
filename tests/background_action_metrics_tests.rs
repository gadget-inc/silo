mod test_helpers;

use std::collections::BTreeMap;
use std::io::Read;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, header};
use http_body_util::BodyExt;
use silo::job_store_shard::{BACKGROUND_ACTION_ZERO_RETENTION_MS, JobStoreShard};
use silo::metrics::{encode_background_action_metrics, metrics_router};
use silo::shard_range::{ShardId, ShardRange};
use tower::ServiceExt;

use test_helpers::*;

const QUEUE_SIZE: &str = "silo_background_actions_queue_size";
const RUNNING_SIZE: &str = "silo_background_actions_running_size";

async fn enqueue_background_action(
    shard: &JobStoreShard,
    tenant: &str,
    user_queue: Option<&str>,
    platform_queue: &str,
) -> String {
    let mut metadata = vec![(
        "platformConcurrencyQueue".to_string(),
        platform_queue.to_string(),
    )];
    if let Some(queue) = user_queue {
        metadata.push(("queue".to_string(), queue.to_string()));
    }
    shard
        .enqueue(
            tenant,
            None,
            10u8,
            now_ms(),
            None,
            msgpack_payload(&serde_json::json!({"test": "background action metrics"})),
            vec![],
            Some(metadata),
            "default",
        )
        .await
        .expect("enqueue")
}

fn render(shard: &Arc<JobStoreShard>, now_ms: i64) -> String {
    let mut out = Vec::new();
    encode_background_action_metrics(&[("s1".to_string(), Arc::clone(shard))], now_ms, &mut out);
    String::from_utf8(out).expect("metrics text is utf-8")
}

/// Sample lines of `text` keyed by everything before the value.
fn samples(text: &str) -> BTreeMap<String, u64> {
    text.lines()
        .filter(|line| !line.starts_with('#') && !line.is_empty())
        .map(|line| {
            let (series, value) = line.rsplit_once(' ').expect("sample has a value");
            (series.to_string(), value.parse().expect("integer value"))
        })
        .collect()
}

fn series(metric: &str, tenant: &str, queue: &str, kind: &str) -> String {
    format!(
        "{metric}{{shard=\"s1\",tenant=\"{tenant}\",task_group=\"default\",queue=\"{queue}\",queue_kind=\"{kind}\"}}"
    )
}

#[silo::test]
async fn background_action_metrics_export_one_series_per_queue() {
    with_timeout!(20000, {
        let (_tmp, shard) = open_temp_shard().await;
        let tenant = "env-render";
        enqueue_background_action(&shard, tenant, Some("user-q"), "platform-q").await;
        enqueue_background_action(&shard, tenant, Some("user-q"), "platform-q").await;
        enqueue_background_action(&shard, tenant, None, "platform-q").await;

        let text = render(&shard, now_ms());
        assert_eq!(
            samples(&text),
            BTreeMap::from([
                (series(QUEUE_SIZE, tenant, "user-q", "explicit"), 2),
                (series(QUEUE_SIZE, tenant, "platform-q", "implicit"), 3),
            ]),
            "{text}"
        );
        for header in [
            format!("# TYPE {QUEUE_SIZE} gauge"),
            format!("# TYPE {RUNNING_SIZE} gauge"),
        ] {
            assert_eq!(text.lines().filter(|line| *line == header).count(), 1);
        }

        let tasks = shard
            .dequeue("w", "default", 3)
            .await
            .expect("dequeue")
            .tasks;
        assert_eq!(tasks.len(), 3);

        // Drained queue_size series report 0 inside the zero retention.
        let text = render(&shard, now_ms());
        assert_eq!(
            samples(&text),
            BTreeMap::from([
                (series(QUEUE_SIZE, tenant, "user-q", "explicit"), 0),
                (series(QUEUE_SIZE, tenant, "platform-q", "implicit"), 0),
                (series(RUNNING_SIZE, tenant, "user-q", "explicit"), 2),
                (series(RUNNING_SIZE, tenant, "platform-q", "implicit"), 3),
            ]),
            "{text}"
        );

        // Each family's samples sit together under its own header.
        let running_header = text
            .find(&format!("# HELP {RUNNING_SIZE} "))
            .expect("running header");
        let (queue_family, running_family) = text.split_at(running_header);
        assert!(!queue_family.contains(&format!("{RUNNING_SIZE}{{")));
        assert!(!running_family.contains(&format!("{QUEUE_SIZE}{{")));
    });
}

#[silo::test]
async fn background_action_metrics_escape_label_values() {
    with_timeout!(20000, {
        let (_tmp, shard) = open_temp_shard().await;
        enqueue_background_action(&shard, "env-escape", Some("a\"b\\c\nd"), "platform-q").await;

        let text = render(&shard, now_ms());
        assert!(
            text.contains(r#",queue="a\"b\\c\nd",queue_kind="explicit"} 1"#),
            "{text}"
        );
    });
}

#[silo::test]
async fn drained_one_job_queues_leave_memory_after_zero_retention() {
    with_timeout!(60000, {
        let (_tmp, shard) = open_temp_shard().await;
        let tenant = "env-one-job-queues";
        let queues = 500;
        let mut job_ids = Vec::new();
        for i in 0..queues {
            let queue = format!("sync-{i}");
            job_ids
                .push(enqueue_background_action(&shard, tenant, Some(&queue), "platform-q").await);
        }
        // One counter per user queue plus the shared platform queue.
        assert_eq!(shard.background_action_queue_counter_entries(), queues + 1);
        assert_eq!(samples(&render(&shard, now_ms())).len(), queues + 1);

        for job_id in &job_ids {
            shard.cancel_job(tenant, job_id).await.expect("cancel");
        }
        let drained_at = now_ms();
        let zeros = samples(&render(&shard, drained_at));
        assert_eq!(zeros.len(), queues + 1);
        assert!(zeros.values().all(|value| *value == 0), "{zeros:?}");

        // Past the zero retention the drained queues are neither exported nor
        // held in memory.
        let text = render(&shard, drained_at + BACKGROUND_ACTION_ZERO_RETENTION_MS + 1);
        assert!(samples(&text).is_empty(), "{text}");
        assert_eq!(shard.background_action_queue_counter_entries(), 0);
    });
}

#[silo::test]
async fn refilled_queue_is_not_dropped_by_its_earlier_drain() {
    with_timeout!(20000, {
        let (_tmp, shard) = open_temp_shard().await;
        let tenant = "env-refill";
        let first = enqueue_background_action(&shard, tenant, Some("user-q"), "platform-q").await;
        shard.cancel_job(tenant, &first).await.expect("cancel");
        enqueue_background_action(&shard, tenant, Some("user-q"), "platform-q").await;

        let text = render(&shard, now_ms() + BACKGROUND_ACTION_ZERO_RETENTION_MS + 1);
        assert_eq!(
            samples(&text),
            BTreeMap::from([
                (series(QUEUE_SIZE, tenant, "user-q", "explicit"), 1),
                (series(QUEUE_SIZE, tenant, "platform-q", "implicit"), 1),
            ]),
            "{text}"
        );
    });
}

async fn get_metrics(app: axum::Router, accept_gzip: bool) -> (Option<String>, Vec<u8>) {
    let mut request = Request::builder().uri("/metrics");
    if accept_gzip {
        request = request.header(header::ACCEPT_ENCODING, "gzip");
    }
    let response = app
        .oneshot(request.body(Body::empty()).expect("request"))
        .await
        .expect("response");
    assert!(response.status().is_success());
    let encoding = response
        .headers()
        .get(header::CONTENT_ENCODING)
        .map(|value| value.to_str().expect("ascii header").to_string());
    let body = response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes()
        .to_vec();
    (encoding, body)
}

#[silo::test]
async fn metrics_endpoint_serves_shard_background_actions_gzipped() {
    with_timeout!(20000, {
        let root = format!("mem-background-action-metrics-{}", ShardId::new());
        let factory = make_shared_data_root_memory_factory(&root, "n1");
        let shard_id = ShardId::new();
        let shard = factory
            .open(&shard_id, &ShardRange::full())
            .await
            .expect("open shard");
        enqueue_background_action(&shard, "env-http", Some("user-q"), "platform-q").await;

        let metrics = silo::metrics::init().expect("metrics");
        metrics.record_enqueue("registry-shard", "registry-tenant");
        let app = metrics_router(Arc::new(metrics.registry().clone()), Some(factory));
        let expected = format!(
            "{QUEUE_SIZE}{{shard=\"{shard_id}\",tenant=\"env-http\",task_group=\"default\",queue=\"user-q\",queue_kind=\"explicit\"}} 1"
        );

        let (encoding, body) = get_metrics(app.clone(), false).await;
        assert_eq!(encoding, None);
        let plain = String::from_utf8(body).expect("utf-8");
        assert!(plain.contains(&expected), "{plain}");
        // Registry metrics are served alongside the shard series.
        assert!(plain.contains("# TYPE silo_jobs_enqueued_total counter"));

        let (encoding, body) = get_metrics(app, true).await;
        assert_eq!(encoding.as_deref(), Some("gzip"));
        let mut decoded = String::new();
        flate2::read::GzDecoder::new(body.as_slice())
            .read_to_string(&mut decoded)
            .expect("gunzip");
        assert!(decoded.contains(&expected), "{decoded}");
    });
}
