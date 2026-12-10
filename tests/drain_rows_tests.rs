//! Drain rows: the enqueue-ordered copies of each non-terminal job's status
//! and info rows (`DRAIN_STATUS`, `DRAIN_INFO`), the setting that turns
//! writing and reading them on, and the sweep that makes an existing shard's
//! rows readable.
//!
//! A shard here changes owners by closing and reopening with a different
//! `drain_rows` setting: an owner with the setting off behaves, for these
//! rows, like a binary that has never heard of them.

mod test_helpers;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use silo::codec::{decode_job_status_owned, encode_job_info, encode_job_status};
use silo::gubernator::MockGubernatorClient;
use silo::instrumented_db::InstrumentedDb;
use silo::job::{ConcurrencyLimit, JobInfo, JobStatus, JobStatusKind, JobView, Limit};
use silo::job_attempt::AttemptOutcome;
use silo::job_store_shard::JobStoreShard;
use silo::job_store_shard::import::{ImportJobParams, ImportedAttempt, ImportedAttemptStatus};
use silo::keys::{
    ParsedDrainRowKey, drain_info_key, drain_rows_backfill_progress_key, drain_rows_complete_key,
    drain_status_key, end_bound, job_info_key, job_info_prefix, job_status_key, job_status_prefix,
    parse_drain_row_key, parse_job_info_key, parse_job_status_key, prefix,
};
use silo::retry::RetryPolicy;
use silo::settings::{Backend, DatabaseConfig, DrainRowsConfig};
use silo::shard_range::ShardRange;
use test_helpers::*;

const TENANT: &str = "-";
const GROUP: &str = "default";
const QUEUE: &str = "drain-queue";

fn drain_off() -> DrainRowsConfig {
    DrainRowsConfig {
        batch_size: 3,
        pause_ms: 0,
        ..Default::default()
    }
}

fn drain_write() -> DrainRowsConfig {
    DrainRowsConfig {
        write: true,
        ..drain_off()
    }
}

fn drain_read() -> DrainRowsConfig {
    DrainRowsConfig {
        read: true,
        ..drain_off()
    }
}

async fn open_shard_with_range(
    path: &std::path::Path,
    range: ShardRange,
    drain_rows: DrainRowsConfig,
) -> Arc<JobStoreShard> {
    let cfg = DatabaseConfig {
        name: "test".to_string(),
        backend: Backend::Fs,
        path: path.to_string_lossy().to_string(),
        slatedb: Some(fast_flush_slatedb_settings()),
        drain_rows,
        ..Default::default()
    };
    JobStoreShard::open(&cfg, MockGubernatorClient::new_arc(), None, range)
        .await
        .expect("open shard")
}

async fn open_shard_at(path: &std::path::Path, drain_rows: DrainRowsConfig) -> Arc<JobStoreShard> {
    open_shard_with_range(path, ShardRange::full(), drain_rows).await
}

/// Open with `read` on and wait for the background sweep to finish.
async fn open_readable(path: &std::path::Path) -> Arc<JobStoreShard> {
    let shard = open_shard_at(path, drain_read()).await;
    wait_until_readable(&shard).await;
    shard
}

async fn wait_until_readable(shard: &JobStoreShard) {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !shard.drain_rows_readable() {
        assert!(
            std::time::Instant::now() < deadline,
            "drain row sweep did not finish"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// The left half of the hashed tenant keyspace, as a split child owns it,
/// with one tenant inside it and one outside.
fn left_child_and_tenants() -> (ShardRange, String, String) {
    let range = ShardRange::new(String::new(), "8000000000000000".to_string());
    let tenant = |inside: bool| {
        (0..)
            .map(|i| format!("tenant-{i}"))
            .find(|tenant| range.contains_tenant(tenant) == inside)
            .expect("a tenant on each side of the split")
    };
    let (inside, outside) = (tenant(true), tenant(false));
    (range, inside, outside)
}

fn gate(max_concurrency: u32) -> Vec<Limit> {
    vec![Limit::Concurrency(ConcurrencyLimit {
        key: QUEUE.to_string(),
        max_concurrency,
    })]
}

/// Enqueue `count` jobs a millisecond apart, due now, with ids
/// `{prefix}-{i:03}`. Ids are assigned in reverse so id order is the
/// opposite of enqueue order.
async fn enqueue_jobs(
    shard: &JobStoreShard,
    tenant: &str,
    prefix: &str,
    count: usize,
    limits: Vec<Limit>,
    retry_policy: Option<RetryPolicy>,
) -> Vec<String> {
    let start = now_ms() - 60_000;
    let mut ids = Vec::with_capacity(count);
    for i in 0..count {
        let id = format!("{prefix}-{:03}", count - 1 - i);
        shard
            .enqueue(
                tenant,
                Some(id.clone()),
                10,
                start + i as i64,
                retry_policy.clone(),
                msgpack_payload(&serde_json::json!({ "job": id })),
                limits.clone(),
                Some(vec![("kind".to_string(), prefix.to_string())]),
                GROUP,
            )
            .await
            .expect("enqueue");
        ids.push(id);
    }
    ids
}

async fn scan_prefix(db: &InstrumentedDb, start: Vec<u8>) -> Vec<(Vec<u8>, bytes::Bytes)> {
    let end = end_bound(&start);
    let mut iter = db.scan::<Vec<u8>, _>(start..end).await.expect("scan");
    let mut rows = Vec::new();
    while let Some(kv) = iter.next().await.expect("scan next") {
        rows.push((kv.key.to_vec(), kv.value));
    }
    rows
}

/// A tenant's drain rows of one family, keyed by job id.
async fn drain_rows_of(
    db: &InstrumentedDb,
    family: u8,
    tenant: &str,
) -> BTreeMap<String, (ParsedDrainRowKey, bytes::Bytes)> {
    let mut rows = BTreeMap::new();
    for (key, value) in scan_prefix(db, vec![family]).await {
        let parsed = parse_drain_row_key(family, &key).expect("drain row key");
        if parsed.tenant != tenant {
            continue;
        }
        let previous = rows.insert(parsed.job_id.clone(), (parsed, value));
        assert!(previous.is_none(), "a job has two drain rows in one family");
    }
    rows
}

/// Check the tenant's drain rows against the rows stored under the job ids:
/// every non-terminal job has both drain rows, keyed at its enqueue time and
/// equal byte for byte, and no other drain row exists. Returns the number of
/// non-terminal jobs.
async fn assert_drain_rows_match(shard: &JobStoreShard, tenant: &str) -> usize {
    let db = shard.db();
    let mut status_rows = drain_rows_of(db, prefix::DRAIN_STATUS, tenant).await;
    let mut info_rows = drain_rows_of(db, prefix::DRAIN_INFO, tenant).await;
    let mut infos = BTreeMap::new();
    for (key, value) in scan_prefix(db, job_info_prefix(tenant)).await {
        let parsed = parse_job_info_key(&key).expect("job info key");
        infos.insert(parsed.job_id, value);
    }

    let mut live = 0;
    for (key, value) in scan_prefix(db, job_status_prefix(tenant)).await {
        let job_id = parse_job_status_key(&key).expect("job status key").job_id;
        let status = decode_job_status_owned(&value).expect("decode status");
        if status.is_terminal() {
            continue;
        }
        live += 1;
        let enqueue_time_ms = status.enqueue_time_ms.expect("status carries enqueue time");
        let (status_key, drain_status) = status_rows
            .remove(&job_id)
            .unwrap_or_else(|| panic!("{job_id}: no drain status row for a {:?} job", status.kind));
        assert_eq!(status_key.enqueue_time_ms, enqueue_time_ms, "{job_id}");
        assert_eq!(drain_status, value, "{job_id}: drain status differs");
        let (info_key, drain_info) = info_rows
            .remove(&job_id)
            .unwrap_or_else(|| panic!("{job_id}: no drain info row for a {:?} job", status.kind));
        assert_eq!(info_key.enqueue_time_ms, enqueue_time_ms, "{job_id}");
        assert_eq!(
            Some(&drain_info),
            infos.get(&job_id),
            "{job_id}: drain info differs"
        );
    }
    assert!(
        status_rows.is_empty(),
        "drain status rows without a non-terminal job: {:?}",
        status_rows.keys().collect::<Vec<_>>()
    );
    assert!(
        info_rows.is_empty(),
        "drain info rows without a non-terminal job: {:?}",
        info_rows.keys().collect::<Vec<_>>()
    );
    live
}

async fn drain_row_count(db: &InstrumentedDb) -> usize {
    count_with_binary_prefix(db, &[prefix::DRAIN_STATUS]).await
        + count_with_binary_prefix(db, &[prefix::DRAIN_INFO]).await
}

async fn succeed(shard: &JobStoreShard, task_id: &str) {
    shard
        .report_attempt_outcome(task_id, AttemptOutcome::Success { result: Vec::new() })
        .await
        .expect("report success");
}

async fn fail(shard: &JobStoreShard, task_id: &str) {
    shard
        .report_attempt_outcome(
            task_id,
            AttemptOutcome::Error {
                error_code: "boom".to_string(),
                error: Vec::new(),
            },
        )
        .await
        .expect("report error");
}

async fn status_of(shard: &JobStoreShard, tenant: &str, job_id: &str) -> JobStatus {
    let raw = shard
        .db()
        .get(job_status_key(tenant, job_id))
        .await
        .expect("get status")
        .expect("status exists");
    decode_job_status_owned(&raw).expect("decode status")
}

/// Dequeue and succeed tasks until `count` jobs have completed.
async fn drain(shard: &JobStoreShard, count: usize) -> Vec<String> {
    let mut done = Vec::with_capacity(count);
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while done.len() < count {
        let tasks = shard
            .dequeue("worker", GROUP, 4)
            .await
            .expect("dequeue")
            .tasks;
        for task in &tasks {
            succeed(shard, task.attempt().task_id()).await;
            done.push(task.job().id().to_string());
        }
        if tasks.is_empty() {
            assert!(
                std::time::Instant::now() < deadline,
                "drained {} of {count}",
                done.len()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    done
}

fn retry_once() -> RetryPolicy {
    RetryPolicy {
        retry_count: 1,
        initial_interval_ms: 3_600_000,
        max_interval_ms: 3_600_000,
        randomize_interval: false,
        backoff_factor: 1.0,
    }
}

#[silo::test]
async fn owner_with_write_keeps_drain_rows_through_every_transition() {
    let tmp = tempfile::tempdir().unwrap();
    let shard = open_shard_at(tmp.path(), drain_write()).await;
    assert!(!shard.drain_rows_readable(), "write alone does not read");

    // Parked behind a limit, running, and unlimited.
    let gated = enqueue_jobs(&shard, TENANT, "gated", 6, gate(2), None).await;
    let retried = enqueue_jobs(&shard, TENANT, "retry", 2, vec![], Some(retry_once())).await;
    assert_eq!(assert_drain_rows_match(&shard, TENANT).await, 8);

    // Running, then succeeded: a terminal job has no drain rows.
    let first = dequeue_tasks_until(&shard, "worker", GROUP, 4).await;
    assert_eq!(assert_drain_rows_match(&shard, TENANT).await, 8);
    for task in &first {
        if task.job().id().starts_with("gated") {
            succeed(&shard, task.attempt().task_id()).await;
        } else {
            // Failed with a retry left: Scheduled again, an hour out.
            fail(&shard, task.attempt().task_id()).await;
        }
    }
    assert_eq!(assert_drain_rows_match(&shard, TENANT).await, 6);
    for id in &retried {
        assert_eq!(
            status_of(&shard, TENANT, id).await.kind,
            JobStatusKind::Scheduled
        );
    }

    // Expedite the retry, run it, and fail it for good.
    shard
        .expedite_job(TENANT, &retried[0])
        .await
        .expect("expedite");
    assert_eq!(assert_drain_rows_match(&shard, TENANT).await, 6);
    let second = dequeue_tasks_until(&shard, "worker", GROUP, 3).await;
    for task in &second {
        if task.job().id() == retried[0] {
            fail(&shard, task.attempt().task_id()).await;
        } else {
            succeed(&shard, task.attempt().task_id()).await;
        }
    }
    assert_eq!(
        status_of(&shard, TENANT, &retried[0]).await.kind,
        JobStatusKind::Failed
    );
    assert_eq!(assert_drain_rows_match(&shard, TENANT).await, 3);

    // Restart the failed job: live again, with both drain rows again.
    shard
        .restart_job(TENANT, &retried[0])
        .await
        .expect("restart");
    assert_eq!(assert_drain_rows_match(&shard, TENANT).await, 4);

    // Cancel a waiting job and a scheduled retry.
    let waiting: Vec<&String> = {
        let mut waiting = Vec::new();
        for id in &gated {
            if status_of(&shard, TENANT, id).await.kind == JobStatusKind::Scheduled {
                waiting.push(id);
            }
        }
        waiting
    };
    shard
        .cancel_job(TENANT, waiting[0])
        .await
        .expect("cancel waiting");
    shard
        .cancel_job(TENANT, &retried[1])
        .await
        .expect("cancel retry");
    assert_eq!(assert_drain_rows_match(&shard, TENANT).await, 2);

    // Delete a terminal job.
    shard
        .delete_job(TENANT, waiting[0])
        .await
        .expect("delete cancelled job");
    assert_eq!(assert_drain_rows_match(&shard, TENANT).await, 2);

    // Drain what is left.
    drain(&shard, 2).await;
    assert_eq!(assert_drain_rows_match(&shard, TENANT).await, 0);
    assert_eq!(drain_row_count(shard.db()).await, 0);
    shard.close().await.expect("close");
}

#[silo::test]
async fn import_and_reimport_keep_drain_rows() {
    let tmp = tempfile::tempdir().unwrap();
    let shard = open_shard_at(tmp.path(), drain_write()).await;
    let failed_attempt = ImportedAttempt {
        status: ImportedAttemptStatus::Failed {
            error_code: "boom".to_string(),
            error: Vec::new(),
        },
        started_at_ms: now_ms() - 10_000,
        finished_at_ms: now_ms() - 9_000,
    };
    let job = |id: &str, retry_count: u32, attempts: Vec<ImportedAttempt>| ImportJobParams {
        id: id.to_string(),
        priority: 10,
        enqueue_time_ms: now_ms() - 20_000,
        start_at_ms: now_ms() + 3_600_000,
        retry_policy: Some(RetryPolicy {
            retry_count,
            ..retry_once()
        }),
        payload: msgpack_payload(&serde_json::json!({ "job": id })),
        limits: vec![],
        metadata: None,
        task_group: GROUP.to_string(),
        attempts,
    };

    // One import lands live, one lands terminal.
    let results = shard
        .import_jobs(
            TENANT,
            vec![
                job("live", 3, vec![failed_attempt.clone()]),
                job("dead", 0, vec![failed_attempt.clone()]),
            ],
        )
        .await
        .expect("import");
    assert!(results.iter().all(|r| r.success), "{results:?}");
    assert_eq!(
        status_of(&shard, TENANT, "dead").await.kind,
        JobStatusKind::Failed
    );
    assert_eq!(assert_drain_rows_match(&shard, TENANT).await, 1);

    // Reimport the terminal job with retries left: live again.
    let results = shard
        .import_jobs(
            TENANT,
            vec![job(
                "dead",
                3,
                vec![failed_attempt.clone(), failed_attempt.clone()],
            )],
        )
        .await
        .expect("reimport to live");
    assert!(results.iter().all(|r| r.success), "{results:?}");
    assert_eq!(assert_drain_rows_match(&shard, TENANT).await, 2);

    // Reimport the live job out of retries: terminal, drain rows gone.
    let results = shard
        .import_jobs(
            TENANT,
            vec![job(
                "live",
                1,
                vec![failed_attempt.clone(), failed_attempt.clone()],
            )],
        )
        .await
        .expect("reimport to terminal");
    assert!(results.iter().all(|r| r.success), "{results:?}");
    assert_eq!(
        status_of(&shard, TENANT, "live").await.kind,
        JobStatusKind::Failed
    );
    assert_eq!(assert_drain_rows_match(&shard, TENANT).await, 1);
    shard.close().await.expect("close");
}

#[silo::test]
async fn owner_with_the_setting_off_writes_no_drain_rows() {
    let tmp = tempfile::tempdir().unwrap();
    let shard = open_shard_at(tmp.path(), drain_off()).await;
    enqueue_jobs(&shard, TENANT, "gated", 5, gate(1), None).await;
    drain(&shard, 2).await;
    assert_eq!(drain_row_count(shard.db()).await, 0);
    assert!(!shard.drain_rows_readable());
    shard.close().await.expect("close");
}

#[silo::test]
async fn sweep_writes_rows_for_a_backlog_enqueued_without_them() {
    let tmp = tempfile::tempdir().unwrap();
    {
        // The owner that built the backlog writes no drain rows.
        let shard = open_shard_at(tmp.path(), drain_off()).await;
        enqueue_jobs(&shard, TENANT, "gated", 14, gate(2), None).await;
        enqueue_jobs(&shard, "other", "gated", 5, gate(1), None).await;
        drain(&shard, 4).await;
        assert_eq!(drain_row_count(shard.db()).await, 0);
        shard.close().await.expect("close");
    }

    let shard = open_shard_at(tmp.path(), drain_read()).await;
    wait_until_readable(&shard).await;
    assert!(
        shard
            .db()
            .get(drain_rows_complete_key())
            .await
            .unwrap()
            .is_some(),
        "the sweep records a completion marker"
    );
    assert!(
        shard
            .db()
            .get(drain_rows_backfill_progress_key())
            .await
            .unwrap()
            .is_none(),
        "the checkpoint is gone once the sweep completes"
    );
    let live = assert_drain_rows_match(&shard, TENANT).await
        + assert_drain_rows_match(&shard, "other").await;
    assert!(live > 0);

    // The rest of the backlog drains through the drain rows, and each job's
    // rows go as it completes.
    let done = drain(&shard, live).await;
    assert_eq!(done.len(), live);
    assert_eq!(assert_drain_rows_match(&shard, TENANT).await, 0);
    assert_eq!(assert_drain_rows_match(&shard, "other").await, 0);
    assert_eq!(drain_row_count(shard.db()).await, 0);
    shard.close().await.expect("close");
}

#[silo::test]
async fn sweep_repairs_rows_an_owner_without_the_setting_left_stale() {
    let tmp = tempfile::tempdir().unwrap();
    {
        let shard = open_readable(tmp.path()).await;
        enqueue_jobs(&shard, TENANT, "gated", 12, gate(2), None).await;
        assert_eq!(assert_drain_rows_match(&shard, TENANT).await, 12);
        shard.close().await.expect("close");
    }
    let (completed, cancelled) = {
        // An owner that does not write drain rows takes the shard: it
        // completes some jobs, cancels one, and enqueues more. The rows of
        // every job it touched are now stale or missing.
        let shard = open_shard_at(tmp.path(), drain_off()).await;
        assert!(
            !shard.drain_rows_readable(),
            "an owner with read off does not read drain rows"
        );
        assert!(
            shard
                .db()
                .get(drain_rows_complete_key())
                .await
                .unwrap()
                .is_none(),
            "an owner with read off withdraws the marker"
        );
        let completed = drain(&shard, 5).await;
        let mut cancelled = None;
        for i in 0..12 {
            let id = format!("gated-{i:03}");
            if status_of(&shard, TENANT, &id).await.kind == JobStatusKind::Scheduled {
                shard.cancel_job(TENANT, &id).await.expect("cancel");
                cancelled = Some(id);
                break;
            }
        }
        enqueue_jobs(&shard, TENANT, "late", 3, gate(2), None).await;
        shard.close().await.expect("close");
        (completed, cancelled.expect("a waiting job to cancel"))
    };

    // The next owner with `read` on cannot read until it has swept.
    let shard = open_shard_at(tmp.path(), drain_read()).await;
    wait_until_readable(&shard).await;
    let live = assert_drain_rows_match(&shard, TENANT).await;
    let statuses = drain_rows_of(shard.db(), prefix::DRAIN_STATUS, TENANT).await;
    for id in completed.iter().chain(std::iter::once(&cancelled)) {
        assert!(!statuses.contains_key(id), "{id}: stale drain row survived");
    }
    assert!(statuses.contains_key("late-000"));

    let done = drain(&shard, live).await;
    assert!(
        !done.contains(&cancelled),
        "a cancelled job is never dispatched"
    );
    for id in &completed {
        assert!(!done.contains(id), "{id} ran twice");
    }
    assert_eq!(drain_row_count(shard.db()).await, 0);
    shard.close().await.expect("close");
}

#[silo::test]
async fn sweep_resumes_from_its_checkpoint() {
    let tmp = tempfile::tempdir().unwrap();
    {
        let shard = open_shard_at(tmp.path(), drain_off()).await;
        enqueue_jobs(&shard, TENANT, "gated", 20, gate(1), None).await;
        shard.close().await.expect("close");
    }
    // An owner with `write` on runs part of the sweep by hand and stops.
    let shard = open_shard_at(tmp.path(), drain_write()).await;
    let checkpoint = serde_json::json!({
        "pass": "Jobs",
        "last_key": hex::encode(job_status_key(TENANT, "gated-009")),
        "rows_scanned": 10,
        "rows_written": 10,
    });
    shard
        .db()
        .put(
            drain_rows_backfill_progress_key(),
            serde_json::to_vec(&checkpoint).unwrap(),
        )
        .await
        .expect("plant checkpoint");
    let result = shard
        .backfill_drain_rows(3, Duration::ZERO)
        .await
        .expect("sweep");
    assert!(result.complete);
    assert_eq!(
        result.rows_written, 20,
        "the sweep wrote only the jobs after its checkpoint"
    );
    // Jobs before the checkpoint were left to the part of the sweep that
    // wrote it, so only the later ten have rows.
    let statuses = drain_rows_of(shard.db(), prefix::DRAIN_STATUS, TENANT).await;
    assert_eq!(statuses.len(), 10, "{:?}", statuses.keys());
    assert!(statuses.contains_key("gated-010"));
    assert!(!statuses.contains_key("gated-009"));
    shard.close().await.expect("close");
}

#[silo::test]
async fn sweep_leaves_other_ranges_alone() {
    let tmp = tempfile::tempdir().unwrap();
    let (range, inside, outside) = left_child_and_tenants();
    {
        let shard = open_shard_at(tmp.path(), drain_off()).await;
        enqueue_jobs(&shard, &inside, "gated", 4, gate(1), None).await;
        enqueue_jobs(&shard, &outside, "gated", 4, gate(1), None).await;
        shard.close().await.expect("close");
    }
    // A split child sweeps only the tenants it owns.
    let shard = open_shard_with_range(tmp.path(), range, drain_read()).await;
    wait_until_readable(&shard).await;
    assert_eq!(
        drain_rows_of(shard.db(), prefix::DRAIN_STATUS, &inside)
            .await
            .len(),
        4
    );
    assert!(
        drain_rows_of(shard.db(), prefix::DRAIN_STATUS, &outside)
            .await
            .is_empty()
    );
    shard.close().await.expect("close");
}

#[silo::test]
async fn dequeue_reads_job_info_from_the_drain_row_only_when_readable() {
    let tmp = tempfile::tempdir().unwrap();
    let shard = open_readable(tmp.path()).await;
    let ids = enqueue_jobs(&shard, TENANT, "plain", 2, vec![], None).await;

    // Give each drain info row a payload the row under the job id does not
    // have, so the payload a worker receives shows which row was read.
    for id in &ids {
        let raw = shard
            .db()
            .get(job_info_key(TENANT, id))
            .await
            .unwrap()
            .expect("job info");
        let view = JobView::new(raw).expect("decode job info");
        let marked = JobInfo {
            id: view.id().to_string(),
            priority: view.priority(),
            enqueue_time_ms: view.enqueue_time_ms(),
            payload: b"from-drain-row".to_vec(),
            retry_policy: None,
            metadata: view.metadata(),
            limits: view.limits(),
            task_group: view.task_group().to_string(),
        };
        shard
            .db()
            .put(
                drain_info_key(TENANT, view.enqueue_time_ms(), id),
                encode_job_info(&marked),
            )
            .await
            .expect("mark drain info");
    }

    let task = dequeue_tasks_until(&shard, "worker", GROUP, 1).await;
    assert_eq!(task[0].job().payload_bytes(), b"from-drain-row");

    // With the marker withdrawn the same read goes to the row under the id.
    shard
        .set_drain_rows_readable(false)
        .await
        .expect("withdraw");
    let task = dequeue_tasks_until(&shard, "worker", GROUP, 1).await;
    assert_ne!(task[0].job().payload_bytes(), b"from-drain-row");
    shard.close().await.expect("close");
}

#[silo::test]
async fn a_missing_drain_row_falls_back_to_the_row_under_the_job_id() {
    let tmp = tempfile::tempdir().unwrap();
    let shard = open_readable(tmp.path()).await;
    enqueue_jobs(&shard, TENANT, "gated", 6, gate(1), None).await;

    // Remove every drain row: each read on the drain path now misses.
    for family in [prefix::DRAIN_STATUS, prefix::DRAIN_INFO] {
        for (key, _) in scan_prefix(shard.db(), vec![family]).await {
            shard.db().delete(key).await.expect("delete drain row");
        }
    }
    let done = drain(&shard, 6).await;
    assert_eq!(done.len(), 6);
    for i in 0..6 {
        assert_eq!(
            status_of(&shard, TENANT, &format!("gated-{i:03}"))
                .await
                .kind,
            JobStatusKind::Succeeded
        );
    }
    shard.close().await.expect("close");
}

#[silo::test]
async fn a_drain_row_never_makes_the_scanner_drop_a_request() {
    let tmp = tempfile::tempdir().unwrap();
    let shard = open_readable(tmp.path()).await;
    let ids = enqueue_jobs(&shard, TENANT, "gated", 4, gate(1), None).await;

    // Make every waiter's drain status row claim another attempt is
    // current, which would make its request stale. The rows under the job
    // ids still say attempt 1 is scheduled.
    for id in &ids {
        let status = status_of(&shard, TENANT, id).await;
        if status.kind != JobStatusKind::Scheduled {
            continue;
        }
        let mut wrong = status.clone();
        wrong.current_attempt = Some(7);
        shard
            .db()
            .put(
                drain_status_key(TENANT, status.enqueue_time_ms.unwrap(), id),
                encode_job_status(&wrong),
            )
            .await
            .expect("plant drain status");
    }

    // Every job still runs exactly once.
    let mut done = drain(&shard, 4).await;
    done.sort();
    let mut expected = ids.clone();
    expected.sort();
    assert_eq!(done, expected);
    assert_eq!(count_concurrency_requests(shard.db()).await, 0);
    shard.close().await.expect("close");
}

/// Rewrite every concurrency request and task row without its job's enqueue
/// time: the rows an owner that does not record it writes.
async fn strip_recorded_enqueue_times(shard: &JobStoreShard) {
    let db = shard.db();
    for (key, value) in scan_prefix(db, silo::keys::concurrency_requests_prefix()).await {
        let tenant = silo::keys::parse_concurrency_request_key(&key)
            .expect("request key")
            .tenant;
        let decoded = silo::codec::decode_concurrency_action(value).expect("decode request");
        assert!(decoded.fb().job_enqueue_time_ms().is_some());
        let et = decoded.fb().variant_as_enqueue_task().expect("request");
        let job_id = et.job_id().unwrap().to_string();
        let info = db
            .get(job_info_key(&tenant, &job_id))
            .await
            .unwrap()
            .expect("job info");
        let action = silo::task::ConcurrencyAction::EnqueueTask {
            start_time_ms: et.start_time_ms(),
            priority: et.priority(),
            job_id,
            attempt_number: et.attempt_number(),
            relative_attempt_number: et.relative_attempt_number(),
            task_group: et.task_group().unwrap().to_string(),
            limit_index: et.limit_index(),
            held_queues: et
                .held_queues()
                .map(|queues| queues.iter().map(str::to_string).collect())
                .unwrap_or_default(),
            task_id: et.task_id().unwrap().to_string(),
            limits: JobView::new(info).expect("decode job info").limits(),
        };
        db.put(key, silo::codec::encode_concurrency_action(&action))
            .await
            .expect("rewrite request");
    }
    for (key, value) in scan_prefix(db, silo::keys::tasks_prefix()).await {
        let decoded = silo::codec::decode_task_validated(value).expect("decode task");
        assert!(decoded.job_enqueue_time_ms().is_some());
        let task = decoded.to_task().expect("owned task");
        db.put(key, silo::codec::encode_task(&task))
            .await
            .expect("rewrite task");
    }
}

/// Give every drain info row in the tenant a payload the row under the job
/// id does not have, so the payload a worker receives shows which was read.
async fn mark_drain_info_rows(shard: &JobStoreShard, tenant: &str) {
    for (key, value) in scan_prefix(shard.db(), vec![prefix::DRAIN_INFO]).await {
        if parse_drain_row_key(prefix::DRAIN_INFO, &key)
            .unwrap()
            .tenant
            != tenant
        {
            continue;
        }
        let view = JobView::new(value).expect("decode drain info");
        let marked = JobInfo {
            id: view.id().to_string(),
            priority: view.priority(),
            enqueue_time_ms: view.enqueue_time_ms(),
            payload: b"from-drain-row".to_vec(),
            retry_policy: None,
            metadata: view.metadata(),
            limits: view.limits(),
            task_group: view.task_group().to_string(),
        };
        shard
            .db()
            .put(key, encode_job_info(&marked))
            .await
            .expect("mark drain info");
    }
}

/// Dequeue and succeed `count` jobs, returning each job's id and whether its
/// payload came from a marked drain info row.
async fn drain_recording_source(shard: &JobStoreShard, count: usize) -> BTreeMap<String, bool> {
    let mut sources = BTreeMap::new();
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while sources.len() < count {
        let tasks = shard
            .dequeue("worker", GROUP, 2)
            .await
            .expect("dequeue")
            .tasks;
        for task in &tasks {
            sources.insert(
                task.job().id().to_string(),
                task.job().payload_bytes() == b"from-drain-row",
            );
            succeed(shard, task.attempt().task_id()).await;
        }
        if tasks.is_empty() {
            assert!(std::time::Instant::now() < deadline, "{sources:?}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    sources
}

#[silo::test]
async fn a_first_attempt_whose_rows_record_no_enqueue_time_is_found_by_its_start_time() {
    let tmp = tempfile::tempdir().unwrap();
    let shard = open_readable(tmp.path()).await;
    // One job holds the slot with a task row; the rest wait on request rows.
    let ids = enqueue_jobs(&shard, TENANT, "gated", 6, gate(1), None).await;
    strip_recorded_enqueue_times(&shard).await;
    // Reopen so no task buffered before the rewrite is dispatched.
    shard.close().await.expect("close");
    let shard = open_readable(tmp.path()).await;
    mark_drain_info_rows(&shard, TENANT).await;

    let sources = drain_recording_source(&shard, ids.len()).await;
    for id in &ids {
        assert_eq!(
            sources.get(id),
            Some(&true),
            "{id}: payload was not read from its drain row"
        );
        assert_eq!(
            status_of(&shard, TENANT, id).await.kind,
            JobStatusKind::Succeeded
        );
    }
    assert_eq!(drain_row_count(shard.db()).await, 0);
    shard.close().await.expect("close");
}

#[silo::test]
async fn a_moved_start_that_records_no_enqueue_time_falls_back_to_the_job_id() {
    let tmp = tempfile::tempdir().unwrap();
    let shard = open_readable(tmp.path()).await;
    // Enqueued for an hour from now, then expedited: the task row's start
    // time is no longer the job's enqueue time.
    let start = now_ms() + 3_600_000;
    for i in 0..3 {
        shard
            .enqueue(
                TENANT,
                Some(format!("moved-{i}")),
                10,
                start + i,
                None,
                msgpack_payload(&serde_json::json!({ "i": i })),
                vec![],
                None,
                GROUP,
            )
            .await
            .expect("enqueue");
        shard
            .expedite_job(TENANT, &format!("moved-{i}"))
            .await
            .expect("expedite");
    }
    strip_recorded_enqueue_times(&shard).await;
    // Reopen so no task buffered before the rewrite is dispatched.
    shard.close().await.expect("close");
    let shard = open_readable(tmp.path()).await;
    mark_drain_info_rows(&shard, TENANT).await;

    let sources = drain_recording_source(&shard, 3).await;
    for i in 0..3 {
        let id = format!("moved-{i}");
        assert_eq!(
            sources.get(&id),
            Some(&false),
            "{id}: the start time is not the enqueue time, so no drain row is found"
        );
        assert_eq!(
            status_of(&shard, TENANT, &id).await.kind,
            JobStatusKind::Succeeded
        );
    }
    shard.close().await.expect("close");
}

/// The enqueue time recorded on the lease for `task_id`.
async fn lease_enqueue_time(shard: &JobStoreShard, task_id: &str) -> Option<i64> {
    let raw = shard
        .db()
        .get(silo::keys::leased_task_key(task_id))
        .await
        .unwrap()
        .expect("lease exists");
    silo::codec::decode_lease(raw)
        .expect("decode lease")
        .job_enqueue_time_ms()
}

/// The enqueue time recorded on the job's one task row.
async fn task_enqueue_time(shard: &JobStoreShard, job_id: &str) -> Option<i64> {
    let mut found = None;
    for (_, value) in scan_prefix(shard.db(), silo::keys::tasks_prefix()).await {
        let decoded = silo::codec::decode_task_validated(value).expect("decode task");
        let task_job = match decoded.to_task().expect("owned task") {
            silo::task::Task::RunAttempt { job_id, .. }
            | silo::task::Task::RequestTicket { job_id, .. }
            | silo::task::Task::CheckRateLimit { job_id, .. } => job_id,
            silo::task::Task::RefreshFloatingLimit { .. } => continue,
        };
        if task_job == job_id {
            assert!(found.is_none(), "{job_id} has two task rows");
            found = Some(decoded.job_enqueue_time_ms());
        }
    }
    found.unwrap_or_else(|| panic!("{job_id} has no task row"))
}

#[silo::test]
async fn rewritten_task_and_lease_rows_keep_the_jobs_enqueue_time() {
    let tmp = tempfile::tempdir().unwrap();
    let shard = open_readable(tmp.path()).await;

    // A heartbeat rewrites the lease.
    let ids = enqueue_jobs(&shard, TENANT, "plain", 1, vec![], None).await;
    let enqueue_time_ms = status_of(&shard, TENANT, &ids[0]).await.enqueue_time_ms;
    assert!(enqueue_time_ms.is_some());
    let task = dequeue_tasks_until(&shard, "worker", GROUP, 1).await;
    let task_id = task[0].attempt().task_id().to_string();
    assert_eq!(lease_enqueue_time(&shard, &task_id).await, enqueue_time_ms);
    shard
        .heartbeat_task("worker", &task_id)
        .await
        .expect("heartbeat");
    assert_eq!(lease_enqueue_time(&shard, &task_id).await, enqueue_time_ms);

    // Failing it for good and restarting it writes a new task row.
    fail(&shard, &task_id).await;
    shard.restart_job(TENANT, &ids[0]).await.expect("restart");
    assert_eq!(task_enqueue_time(&shard, &ids[0]).await, enqueue_time_ms);

    // Expediting a future ticket rewrites the ticket.
    let start = now_ms() + 3_600_000;
    shard
        .enqueue(
            TENANT,
            Some("ticket".to_string()),
            10,
            start,
            None,
            msgpack_payload(&serde_json::json!({})),
            gate(1),
            None,
            GROUP,
        )
        .await
        .expect("enqueue future ticket");
    assert_eq!(task_enqueue_time(&shard, "ticket").await, Some(start));
    shard
        .expedite_job(TENANT, "ticket")
        .await
        .expect("expedite");
    assert_eq!(task_enqueue_time(&shard, "ticket").await, Some(start));
    shard.close().await.expect("close");
}

#[silo::test]
async fn retries_and_expedited_jobs_drain_with_drain_rows_readable() {
    let tmp = tempfile::tempdir().unwrap();
    let shard = open_readable(tmp.path()).await;
    let ids = enqueue_jobs(
        &shard,
        TENANT,
        "gated",
        5,
        gate(1),
        Some(RetryPolicy {
            initial_interval_ms: 1,
            max_interval_ms: 1,
            ..retry_once()
        }),
    )
    .await;

    // Fail each job's first attempt; its retry is due a millisecond later
    // and queues behind the limit again, out of enqueue order.
    let mut attempts = BTreeMap::<String, u32>::new();
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while attempts.values().filter(|n| **n == 2).count() < ids.len() {
        assert!(std::time::Instant::now() < deadline, "{attempts:?}");
        let tasks = shard
            .dequeue("worker", GROUP, 2)
            .await
            .expect("dequeue")
            .tasks;
        for task in &tasks {
            let seen = attempts.entry(task.job().id().to_string()).or_default();
            *seen += 1;
            if *seen == 1 {
                fail(&shard, task.attempt().task_id()).await;
            } else {
                succeed(&shard, task.attempt().task_id()).await;
            }
        }
        if tasks.is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_drain_rows_match(&shard, TENANT).await;
    }
    for id in &ids {
        assert_eq!(
            status_of(&shard, TENANT, id).await.kind,
            JobStatusKind::Succeeded
        );
    }
    assert_eq!(drain_row_count(shard.db()).await, 0);
    shard.close().await.expect("close");
}

#[silo::test]
async fn split_cleanup_removes_drain_rows_outside_the_range() {
    let tmp = tempfile::tempdir().unwrap();
    let (range, inside, outside) = left_child_and_tenants();
    {
        let shard = open_shard_at(tmp.path(), drain_write()).await;
        enqueue_jobs(&shard, &inside, "gated", 3, gate(1), None).await;
        enqueue_jobs(&shard, &outside, "gated", 3, gate(1), None).await;
        shard.close().await.expect("close");
    }
    let shard = open_shard_with_range(tmp.path(), range.clone(), drain_write()).await;
    shard
        .after_split_cleanup_defunct_data(&range, 100)
        .await
        .expect("split cleanup");
    for family in [prefix::DRAIN_STATUS, prefix::DRAIN_INFO] {
        assert_eq!(drain_rows_of(shard.db(), family, &inside).await.len(), 3);
        assert!(drain_rows_of(shard.db(), family, &outside).await.is_empty());
    }
    shard.close().await.expect("close");
}
