mod test_helpers;

use std::collections::BTreeMap;
use std::io::Read;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, header};
use http_body_util::BodyExt;
use silo::job_store_shard::{BACKGROUND_ACTION_ZERO_RETENTION_MS, JobStoreShard};
use silo::metrics::{
    BACKGROUND_ACTION_OVERFLOW_QUEUE, BACKGROUND_ACTION_QUEUE_SERIES_LIMIT,
    encode_background_action_metrics, metrics_router,
};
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
    enqueue_background_action_in(shard, tenant, user_queue, platform_queue, "default").await
}

async fn enqueue_background_action_in(
    shard: &JobStoreShard,
    tenant: &str,
    user_queue: Option<&str>,
    platform_queue: &str,
    task_group: &str,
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
            task_group,
        )
        .await
        .expect("enqueue")
}

fn render(shard: &Arc<JobStoreShard>, now_ms: i64) -> String {
    let mut out = Vec::new();
    encode_background_action_metrics(&[("s1".to_string(), Arc::clone(shard))], now_ms, &mut out);
    String::from_utf8(out).expect("metrics text is utf-8")
}

/// Sample lines of `text` keyed by everything before the value. Panics if a
/// series appears twice.
fn samples(text: &str) -> BTreeMap<String, u64> {
    let mut samples = BTreeMap::new();
    for line in text
        .lines()
        .filter(|line| !line.starts_with('#') && !line.is_empty())
    {
        let (series, value) = line.rsplit_once(' ').expect("sample has a value");
        let previous = samples.insert(series.to_string(), value.parse().expect("integer value"));
        assert!(
            previous.is_none(),
            "series {series} appears twice in:\n{text}"
        );
    }
    samples
}

fn series(metric: &str, tenant: &str, queue: &str, kind: &str) -> String {
    series_in(metric, tenant, "default", queue, kind)
}

fn series_in(metric: &str, tenant: &str, task_group: &str, queue: &str, kind: &str) -> String {
    format!(
        "{metric}{{shard=\"s1\",tenant=\"{tenant}\",task_group=\"{task_group}\",queue=\"{queue}\",queue_kind=\"{kind}\"}}"
    )
}

fn overflow_series(metric: &str, tenant: &str, kind: &str) -> String {
    overflow_series_in(metric, tenant, "default", kind)
}

fn overflow_series_in(metric: &str, tenant: &str, task_group: &str, kind: &str) -> String {
    format!(
        "{metric}{{shard=\"s1\",tenant=\"{tenant}\",task_group=\"{task_group}\",queue=\"{BACKGROUND_ACTION_OVERFLOW_QUEUE}\",queue_kind=\"{kind}\",queue_overflow=\"true\"}}"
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
        // The export is capped: the limit's worth of user queues, one overflow
        // series for the rest, and the platform queue.
        let live = samples(&render(&shard, now_ms()));
        assert_eq!(live.len(), BACKGROUND_ACTION_QUEUE_SERIES_LIMIT + 2);
        assert_eq!(
            live.get(&overflow_series(QUEUE_SIZE, tenant, "explicit")),
            Some(&((queues - BACKGROUND_ACTION_QUEUE_SERIES_LIMIT) as u64))
        );

        for job_id in &job_ids {
            shard.cancel_job(tenant, job_id).await.expect("cancel");
        }
        let drained_at = now_ms();
        let zeros = samples(&render(&shard, drained_at));
        assert_eq!(zeros.len(), BACKGROUND_ACTION_QUEUE_SERIES_LIMIT + 2);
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

#[silo::test]
async fn background_action_metrics_export_largest_queues_and_sum_the_rest() {
    with_timeout!(60000, {
        let (_tmp, shard) = open_temp_shard().await;
        let tenant = "env-capped";
        for (queue, jobs) in [("big-a", 3), ("big-b", 2), ("big-c", 2)] {
            for _ in 0..jobs {
                enqueue_background_action(&shard, tenant, Some(queue), "platform-q").await;
            }
        }
        let small_queues = 120;
        for i in 0..small_queues {
            let queue = format!("q-{i:03}");
            enqueue_background_action(&shard, tenant, Some(&queue), "platform-q").await;
        }

        let text = render(&shard, now_ms());
        // The three largest queues, then the one-job queues with the smallest
        // names until the limit is reached; the rest fold into the overflow.
        let kept_small = BACKGROUND_ACTION_QUEUE_SERIES_LIMIT - 3;
        let mut expected = BTreeMap::from([
            (series(QUEUE_SIZE, tenant, "big-a", "explicit"), 3),
            (series(QUEUE_SIZE, tenant, "big-b", "explicit"), 2),
            (series(QUEUE_SIZE, tenant, "big-c", "explicit"), 2),
            (
                overflow_series(QUEUE_SIZE, tenant, "explicit"),
                (small_queues - kept_small) as u64,
            ),
            (
                series(QUEUE_SIZE, tenant, "platform-q", "implicit"),
                7 + small_queues as u64,
            ),
        ]);
        for i in 0..kept_small {
            expected.insert(
                series(QUEUE_SIZE, tenant, &format!("q-{i:03}"), "explicit"),
                1,
            );
        }
        let exported = samples(&text);
        assert_eq!(exported, expected, "{text}");

        // The explicit series still add up to every job in a user queue.
        let explicit_total: u64 = exported
            .iter()
            .filter(|(series, _)| series.contains("queue_kind=\"explicit\""))
            .map(|(_, value)| value)
            .sum();
        assert_eq!(explicit_total, 7 + small_queues as u64);
    });
}

#[silo::test]
async fn overflow_series_are_per_queue_kind_and_marked() {
    with_timeout!(60000, {
        let (_tmp, shard) = open_temp_shard().await;
        let tenant = "env-overflow-kinds";
        let queues = 60;
        for i in 0..queues {
            let user_queue = format!("user-{i:02}");
            let platform_queue = format!("platform-{i:02}");
            enqueue_background_action(&shard, tenant, Some(&user_queue), &platform_queue).await;
        }
        // A user queue named like the overflow series stays a series of its own.
        enqueue_background_action(
            &shard,
            tenant,
            Some(BACKGROUND_ACTION_OVERFLOW_QUEUE),
            "platform-60",
        )
        .await;

        let text = render(&shard, now_ms());
        let exported = samples(&text);
        let limit = BACKGROUND_ACTION_QUEUE_SERIES_LIMIT;
        assert_eq!(exported.len(), 2 * (limit + 1), "{text}");

        // `<other queues>` sorts before `user-..`, so it keeps a slot.
        assert_eq!(
            exported.get(&series(
                QUEUE_SIZE,
                tenant,
                BACKGROUND_ACTION_OVERFLOW_QUEUE,
                "explicit"
            )),
            Some(&1)
        );
        assert_eq!(
            exported.get(&overflow_series(QUEUE_SIZE, tenant, "explicit")),
            Some(&((queues + 1 - limit) as u64))
        );
        assert_eq!(
            exported.get(&overflow_series(QUEUE_SIZE, tenant, "implicit")),
            Some(&((queues + 1 - limit) as u64))
        );
        assert_eq!(
            text.lines()
                .filter(|line| line.contains("queue_overflow=\"true\""))
                .count(),
            2,
            "{text}"
        );
    });
}

#[silo::test]
async fn queues_are_ranked_by_their_total_across_task_groups() {
    with_timeout!(60000, {
        let (_tmp, shard) = open_temp_shard().await;
        let tenant = "env-task-groups";
        let small_queues = 60;
        for i in 0..small_queues {
            let queue = format!("q-{i:02}");
            enqueue_background_action_in(&shard, tenant, Some(&queue), "platform-q", "default")
                .await;
        }
        // `zz-split` holds one job in `default`, which alone would rank it last
        // there, and three in `high`. Its total of four ranks it first.
        enqueue_background_action_in(&shard, tenant, Some("zz-split"), "platform-q", "default")
            .await;
        for _ in 0..3 {
            enqueue_background_action_in(&shard, tenant, Some("zz-split"), "platform-q", "high")
                .await;
        }

        let text = render(&shard, now_ms());
        let kept_small = BACKGROUND_ACTION_QUEUE_SERIES_LIMIT - 1;
        let mut expected = BTreeMap::from([
            // Exported in every task group it has jobs in.
            (
                series_in(QUEUE_SIZE, tenant, "default", "zz-split", "explicit"),
                1,
            ),
            (
                series_in(QUEUE_SIZE, tenant, "high", "zz-split", "explicit"),
                3,
            ),
            (
                overflow_series_in(QUEUE_SIZE, tenant, "default", "explicit"),
                (small_queues - kept_small) as u64,
            ),
            (
                series_in(QUEUE_SIZE, tenant, "default", "platform-q", "implicit"),
                small_queues as u64 + 1,
            ),
            (
                series_in(QUEUE_SIZE, tenant, "high", "platform-q", "implicit"),
                3,
            ),
        ]);
        for i in 0..kept_small {
            expected.insert(
                series_in(
                    QUEUE_SIZE,
                    tenant,
                    "default",
                    &format!("q-{i:02}"),
                    "explicit",
                ),
                1,
            );
        }
        assert_eq!(samples(&text), expected, "{text}");
    });
}

#[silo::test]
async fn overflow_is_summed_per_task_group() {
    with_timeout!(60000, {
        let (_tmp, shard) = open_temp_shard().await;
        let tenant = "env-overflow-task-groups";
        for i in 0..BACKGROUND_ACTION_QUEUE_SERIES_LIMIT {
            let queue = format!("kept-{i:02}");
            for _ in 0..2 {
                enqueue_background_action_in(&shard, tenant, Some(&queue), "platform-q", "default")
                    .await;
            }
        }
        let folded_in_default = 5;
        for i in 0..folded_in_default {
            let queue = format!("folded-default-{i}");
            enqueue_background_action_in(&shard, tenant, Some(&queue), "platform-q", "default")
                .await;
        }
        let folded_in_high = 3;
        for i in 0..folded_in_high {
            let queue = format!("folded-high-{i}");
            enqueue_background_action_in(&shard, tenant, Some(&queue), "platform-q", "high").await;
        }

        let text = render(&shard, now_ms());
        let kept_jobs = 2 * BACKGROUND_ACTION_QUEUE_SERIES_LIMIT as u64;
        let mut expected = BTreeMap::from([
            (
                overflow_series_in(QUEUE_SIZE, tenant, "default", "explicit"),
                folded_in_default,
            ),
            (
                overflow_series_in(QUEUE_SIZE, tenant, "high", "explicit"),
                folded_in_high,
            ),
            (
                series_in(QUEUE_SIZE, tenant, "default", "platform-q", "implicit"),
                kept_jobs + folded_in_default,
            ),
            (
                series_in(QUEUE_SIZE, tenant, "high", "platform-q", "implicit"),
                folded_in_high,
            ),
        ]);
        for i in 0..BACKGROUND_ACTION_QUEUE_SERIES_LIMIT {
            expected.insert(
                series_in(
                    QUEUE_SIZE,
                    tenant,
                    "default",
                    &format!("kept-{i:02}"),
                    "explicit",
                ),
                2,
            );
        }
        assert_eq!(samples(&text), expected, "{text}");
    });
}
