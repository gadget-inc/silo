//! Lifecycle maintenance of the moved-start list (`IDX_MOVED_START`): an
//! entry for each first-attempt Scheduled job whose next attempt and enqueue
//! time can still fall on opposite sides of the clock, kept in step with
//! every status write, and removed with the job, its transition out of
//! `ScheduledFirst`, or a split's cleanup.

mod test_helpers;

use silo::job::{
    ConcurrencyLimit, GubernatorAlgorithm, GubernatorRateLimit, JobStatusKind, Limit,
    RateLimitRetryPolicy,
};
use silo::job_attempt::AttemptOutcome;
use silo::job_store_shard::JobStoreShard;
use silo::job_store_shard::import::{ImportJobParams, ImportedAttempt, ImportedAttemptStatus};
use silo::retry::RetryPolicy;
use silo::shard_range::ShardRange;
use test_helpers::*;

const PRIORITY: u8 = 20;
const HOUR_MS: i64 = 3_600_000;

async fn enqueue_with(
    shard: &JobStoreShard,
    tenant: &str,
    id: &str,
    start_at_ms: i64,
    retry_policy: Option<RetryPolicy>,
) {
    shard
        .enqueue(
            tenant,
            Some(id.to_string()),
            PRIORITY,
            start_at_ms,
            retry_policy,
            msgpack_payload(&serde_json::json!({"id": id})),
            vec![],
            None,
            "default",
        )
        .await
        .expect("enqueue");
}

/// Dequeue every due task on `default` and report `outcome` for each.
async fn run_due_attempts(shard: &JobStoreShard, outcome: AttemptOutcome) -> usize {
    let tasks = shard
        .dequeue("worker", "default", 100)
        .await
        .expect("dequeue")
        .tasks;
    for task in &tasks {
        shard
            .report_attempt_outcome(task.attempt().task_id(), outcome.clone())
            .await
            .expect("report_attempt_outcome");
    }
    tasks.len()
}

/// Lease exactly `count` due tasks on `default`, polling as the broker
/// fills, and report `outcome` for each.
async fn run_attempts(shard: &JobStoreShard, count: usize, outcome: AttemptOutcome) {
    for task_id in dequeue_task_ids_until(shard, "worker", "default", count).await {
        shard
            .report_attempt_outcome(&task_id, outcome.clone())
            .await
            .expect("report_attempt_outcome");
    }
}

fn ids(entries: &[MovedStartEntry]) -> Vec<&str> {
    entries.iter().map(|e| e.job_id.as_str()).collect()
}

fn immediate_retry() -> RetryPolicy {
    RetryPolicy {
        retry_count: 3,
        initial_interval_ms: 0,
        max_interval_ms: 1,
        randomize_interval: false,
        backoff_factor: 1.0,
    }
}

#[silo::test]
async fn enqueues_at_their_start_time_never_list() {
    let (_tmp, shard) = open_temp_shard().await;
    let now = now_ms();
    enqueue_with(&shard, "-", "future", now + HOUR_MS, None).await;
    enqueue_with(&shard, "-", "far-future", now + 1_000 * HOUR_MS, None).await;
    enqueue_with(&shard, "-", "now", now, None).await;
    enqueue_with(&shard, "-", "past", now - HOUR_MS, None).await;
    // An immediate enqueue keeps the given start as its enqueue time and
    // schedules the attempt at the write time; both are already past.
    enqueue_with(&shard, "-", "zero", 0, None).await;
    enqueue_with(&shard, "-", "negative", -5, None).await;

    let zero = shard
        .get_job_status("-", "zero")
        .await
        .expect("status")
        .expect("exists");
    assert_ne!(zero.next_attempt_starts_after_ms, Some(0));
    assert!(
        assert_moved_start_list_consistent(&shard, "-")
            .await
            .is_empty()
    );
}

#[silo::test]
async fn expedite_lists_a_future_first_attempt_until_it_runs() {
    let (_tmp, shard) = open_temp_shard().await;
    let start = now_ms() + HOUR_MS;
    enqueue_with(&shard, "-", "job", start, None).await;
    assert!(
        assert_moved_start_list_consistent(&shard, "-")
            .await
            .is_empty()
    );

    shard.expedite_job("-", "job").await.expect("expedite");
    let listed = assert_moved_start_list_consistent(&shard, "-").await;
    assert_eq!(ids(&listed), ["job"]);
    assert_eq!(listed[0].enqueue_time_ms, start);
    assert_eq!(listed[0].priority, PRIORITY);
    let next = listed[0]
        .next_attempt_starts_after_ms
        .expect("next attempt");
    assert!(next < start && next <= now_ms(), "{listed:?}");

    // Leasing moves the job to Running, which takes it off the list.
    let tasks = shard
        .dequeue("worker", "default", 1)
        .await
        .expect("dequeue")
        .tasks;
    assert_eq!(tasks.len(), 1);
    assert!(
        assert_moved_start_list_consistent(&shard, "-")
            .await
            .is_empty()
    );

    shard
        .report_attempt_outcome(
            tasks[0].attempt().task_id(),
            AttemptOutcome::Success { result: vec![] },
        )
        .await
        .expect("report");
    assert!(
        assert_moved_start_list_consistent(&shard, "-")
            .await
            .is_empty()
    );
}

#[silo::test]
async fn cancel_and_delete_take_an_expedited_job_off_the_list() {
    let (_tmp, shard) = open_temp_shard().await;
    let start = now_ms() + HOUR_MS;
    enqueue_with(&shard, "-", "cancelled", start, None).await;
    enqueue_with(&shard, "-", "kept", start + 1, None).await;
    shard
        .expedite_job("-", "cancelled")
        .await
        .expect("expedite");
    shard.expedite_job("-", "kept").await.expect("expedite");
    assert_eq!(
        ids(&assert_moved_start_list_consistent(&shard, "-").await),
        ["kept", "cancelled"],
        "newest enqueue first"
    );

    shard.cancel_job("-", "cancelled").await.expect("cancel");
    assert_eq!(
        ids(&assert_moved_start_list_consistent(&shard, "-").await),
        ["kept"]
    );
    shard.delete_job("-", "cancelled").await.expect("delete");
    assert_eq!(
        ids(&assert_moved_start_list_consistent(&shard, "-").await),
        ["kept"]
    );
}

#[silo::test]
async fn retries_and_restarts_never_list() {
    let (_tmp, shard) = open_temp_shard().await;
    let now = now_ms();
    // A retry is scheduled after its backoff while its enqueue time stays
    // put, but it lists under `ScheduledRetry`, not `ScheduledFirst`.
    enqueue_with(
        &shard,
        "-",
        "retried",
        now - HOUR_MS,
        Some(RetryPolicy {
            retry_count: 3,
            initial_interval_ms: HOUR_MS,
            max_interval_ms: HOUR_MS,
            randomize_interval: false,
            backoff_factor: 1.0,
        }),
    )
    .await;
    enqueue_with(&shard, "-", "failed", now - HOUR_MS, None).await;
    let error = AttemptOutcome::Error {
        error_code: "E".to_string(),
        error: vec![],
    };
    run_attempts(&shard, 2, error).await;

    let retried = shard
        .get_job_status("-", "retried")
        .await
        .expect("status")
        .expect("exists");
    assert_eq!(retried.kind, JobStatusKind::Scheduled);
    assert_eq!(retried.current_attempt, Some(2));
    assert!(retried.next_attempt_starts_after_ms > Some(now));
    assert!(
        assert_moved_start_list_consistent(&shard, "-")
            .await
            .is_empty()
    );

    // Expediting the retry still leaves it in `ScheduledRetry`.
    shard.expedite_job("-", "retried").await.expect("expedite");
    assert!(
        assert_moved_start_list_consistent(&shard, "-")
            .await
            .is_empty()
    );

    // A restart schedules a new attempt number, so it is not a first attempt.
    shard.restart_job("-", "failed").await.expect("restart");
    let restarted = shard
        .get_job_status("-", "failed")
        .await
        .expect("status")
        .expect("exists");
    assert_eq!(restarted.kind, JobStatusKind::Scheduled);
    assert_eq!(restarted.current_attempt, Some(2));
    assert!(
        assert_moved_start_list_consistent(&shard, "-")
            .await
            .is_empty()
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

/// An over-limit rate check moves a first attempt's next attempt past its
/// enqueue time without a new attempt number: the job lists until it runs.
#[silo::test]
async fn rate_limit_retry_lists_the_first_attempt() {
    let (_tmp, shard) =
        open_temp_shard_with_rate_limiter(std::sync::Arc::new(AlwaysOverLimit)).await;
    let now = now_ms();
    let rate_limit = GubernatorRateLimit {
        name: "api".to_string(),
        unique_key: "moved-start".to_string(),
        limit: 1,
        duration_ms: 60_000,
        hits: 1,
        algorithm: GubernatorAlgorithm::TokenBucket,
        behavior: 0,
        retry_policy: RateLimitRetryPolicy {
            initial_backoff_ms: 60_000,
            max_backoff_ms: 60_000,
            backoff_multiplier: 1.0,
            max_retries: 10,
        },
    };
    shard
        .enqueue(
            "-",
            Some("limited".to_string()),
            PRIORITY,
            now,
            None,
            msgpack_payload(&serde_json::json!({})),
            vec![Limit::RateLimit(rate_limit)],
            None,
            "default",
        )
        .await
        .expect("enqueue limited");
    assert!(
        assert_moved_start_list_consistent(&shard, "-")
            .await
            .is_empty()
    );

    let tasks = shard
        .dequeue("worker", "default", 1)
        .await
        .expect("dequeue")
        .tasks;
    assert!(tasks.is_empty(), "an over-limit job must not lease");
    let listed = poll_until(
        || async { moved_start_entries(shard.db(), "-").await },
        |entries| !entries.is_empty(),
        5_000,
    )
    .await;
    assert_eq!(ids(&listed), ["limited"]);
    assert_eq!(listed[0].enqueue_time_ms, now);
    assert!(
        listed[0].next_attempt_starts_after_ms >= Some(now + 60_000),
        "{listed:?}"
    );
    assert_moved_start_list_consistent(&shard, "-").await;

    // Cancelling the parked job takes it off the list.
    shard.cancel_job("-", "limited").await.expect("cancel");
    assert!(
        assert_moved_start_list_consistent(&shard, "-")
            .await
            .is_empty()
    );
}

fn import(id: &str, enqueue_time_ms: i64, start_at_ms: i64) -> ImportJobParams {
    ImportJobParams {
        id: id.to_string(),
        priority: PRIORITY,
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

/// An import carries its enqueue time and start time separately, so a job
/// enqueued in the past and scheduled in the future lists; reimporting it
/// as terminal takes it off.
#[silo::test]
async fn import_lists_a_job_whose_start_is_not_its_enqueue_time() {
    let (_tmp, shard) = open_temp_shard().await;
    let now = now_ms();
    let results = shard
        .import_jobs(
            "-",
            vec![
                import("moved", now - HOUR_MS, now + HOUR_MS),
                import("aligned", now + HOUR_MS, now + HOUR_MS),
                import("immediate", now - HOUR_MS, 0),
            ],
        )
        .await
        .expect("import");
    assert!(results.iter().all(|r| r.success), "{results:?}");
    let listed = assert_moved_start_list_consistent(&shard, "-").await;
    assert_eq!(ids(&listed), ["moved"]);
    assert_eq!(listed[0].next_attempt_starts_after_ms, Some(now + HOUR_MS));

    let mut terminal = import("moved", now - HOUR_MS, now + HOUR_MS);
    terminal.attempts = vec![ImportedAttempt {
        status: ImportedAttemptStatus::Succeeded { result: vec![1] },
        started_at_ms: now - 2_000,
        finished_at_ms: now - 1_000,
    }];
    let results = shard
        .import_jobs("-", vec![terminal])
        .await
        .expect("reimport");
    assert_eq!(results[0].status, JobStatusKind::Succeeded, "{results:?}");
    assert!(
        assert_moved_start_list_consistent(&shard, "-")
            .await
            .is_empty()
    );
}

#[silo::test]
async fn post_split_cleanup_removes_entries_outside_range() {
    let (_tmp, shard) = open_temp_shard().await;
    let start = now_ms() + HOUR_MS;
    // Tenant hashes: zzz (6d85...) is inside [, 8000...), aaa (ae01...) is outside.
    for (tenant, id) in [("aaa", "a1"), ("aaa", "a2"), ("zzz", "z1")] {
        enqueue_with(&shard, tenant, id, start, None).await;
        shard.expedite_job(tenant, id).await.expect("expedite");
    }
    assert_eq!(moved_start_entries(shard.db(), "aaa").await.len(), 2);
    shard.db().flush().await.expect("flush");

    let left_range = ShardRange::new("", "8000000000000000");
    let result = shard
        .after_split_cleanup_defunct_data(&left_range, 10)
        .await
        .expect("cleanup");
    assert!(result.complete);

    assert!(moved_start_entries(shard.db(), "aaa").await.is_empty());
    assert_eq!(ids(&moved_start_entries(shard.db(), "zzz").await), ["z1"]);
}

/// Random enqueues, expedites, attempts, cancels, deletes, and restarts
/// over many jobs keep the list equal to what the statuses call for after
/// every step.
#[silo::test]
async fn random_transitions_keep_the_list_in_step_with_the_statuses() {
    use rand::{Rng, SeedableRng};
    let (_tmp, shard) = open_temp_shard().await;
    let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(0x005E_ED0F);
    let mut next_id = 0usize;
    let mut ids_made: Vec<String> = Vec::new();
    let error = AttemptOutcome::Error {
        error_code: "E".to_string(),
        error: vec![],
    };

    for step in 0..400 {
        let now = now_ms();
        match rng.random_range(0..10) {
            0..=2 => {
                let id = format!("job-{next_id:04}");
                next_id += 1;
                let start = match rng.random_range(0..5) {
                    0 => now + rng.random_range(1..1_000) * HOUR_MS,
                    1 => now + HOUR_MS + rng.random_range(0..1_000),
                    2 => now - rng.random_range(1..1_000) * 1_000,
                    3 => 0,
                    _ => now,
                };
                let retry = rng.random_bool(0.5).then(immediate_retry);
                enqueue_with(&shard, "-", &id, start, retry).await;
                ids_made.push(id);
            }
            3 | 4 => {
                if let Some(id) = pick(&mut rng, &ids_made) {
                    let _ = shard.expedite_job("-", id).await;
                }
            }
            5 | 6 => {
                let outcome = if rng.random_bool(0.5) {
                    AttemptOutcome::Success { result: vec![] }
                } else {
                    error.clone()
                };
                run_due_attempts(&shard, outcome).await;
            }
            7 => {
                if let Some(id) = pick(&mut rng, &ids_made) {
                    let _ = shard.cancel_job("-", id).await;
                }
            }
            8 => {
                if let Some(id) = pick(&mut rng, &ids_made) {
                    let _ = shard.restart_job("-", id).await;
                }
            }
            _ => {
                if let Some(id) = pick(&mut rng, &ids_made).cloned()
                    && shard.delete_job("-", &id).await.is_ok()
                {
                    ids_made.retain(|other| other != &id);
                }
            }
        }
        if step % 10 == 9 {
            assert_moved_start_list_consistent(&shard, "-").await;
        }
    }
    let listed = assert_moved_start_list_consistent(&shard, "-").await;
    assert!(
        !listed.is_empty(),
        "the sequence should leave some expedited first attempts listed"
    );
}

fn pick<'a>(rng: &mut impl rand::Rng, ids: &'a [String]) -> Option<&'a String> {
    (!ids.is_empty()).then(|| &ids[rng.random_range(0..ids.len())])
}

/// Two first attempts due now share a concurrency queue of one. Waiting for
/// the queue and being granted its slot leave the second job's next attempt
/// at its enqueue time, so neither job is ever listed.
#[silo::test]
async fn waiting_on_a_concurrency_queue_never_lists_a_first_attempt() {
    let (_tmp, shard) = open_temp_shard().await;
    let now = now_ms();
    for id in ["holder", "waiter"] {
        shard
            .enqueue(
                "-",
                Some(id.to_string()),
                PRIORITY,
                now,
                None,
                msgpack_payload(&serde_json::json!({"id": id})),
                vec![Limit::Concurrency(ConcurrencyLimit {
                    key: "q".to_string(),
                    max_concurrency: 1,
                })],
                None,
                "default",
            )
            .await
            .expect("enqueue");
    }
    let queued = || async { count_concurrency_requests(shard.db()).await };
    poll_until(queued, |requests| *requests == 1, 10_000).await;
    let success = AttemptOutcome::Success { result: vec![] };

    // The holder's release grants the slot to the waiter, whose request row
    // goes away.
    run_attempts(&shard, 1, success.clone()).await;
    poll_until(queued, |requests| *requests == 0, 10_000).await;
    let granted = shard
        .get_job_status("-", "waiter")
        .await
        .expect("get_job_status")
        .expect("status exists");
    assert_eq!(granted.kind, JobStatusKind::Scheduled);
    assert_eq!(granted.next_attempt_starts_after_ms, Some(now));
    assert!(
        assert_moved_start_list_consistent(&shard, "-")
            .await
            .is_empty()
    );

    run_attempts(&shard, 1, success).await;
    assert!(
        assert_moved_start_list_consistent(&shard, "-")
            .await
            .is_empty()
    );
}
