//! The version-4 listing-index backfill: the sweep that writes the
//! moved-start list (`IDX_MOVED_START`) for jobs whose statuses were written
//! before it was maintained, removes entries no status calls for, and
//! records version 4 in the completion marker.

mod test_helpers;

use std::sync::Arc;
use std::time::Duration;

use silo::gubernator::MockGubernatorClient;
use silo::instrumented_db::InstrumentedDb;
use silo::job::ListingSegment;
use silo::job_store_shard::{
    JobStoreShard, METADATA_ENQUEUE_TIME_INDEX_VERSION, MOVED_START_LIST_VERSION,
};
use silo::keys::{
    StatusEnqueueTimeIndexValue, enqueue_time_index_backfill_complete_key,
    enqueue_time_index_backfill_progress_key, idx_moved_start_key, idx_status_enqueue_time_key,
};
use silo::settings::{Backend, DatabaseConfig, EnqueueTimeIndexBackfillConfig};
use silo::shard_range::ShardRange;
use test_helpers::*;

const TENANT: &str = "-";
const PRIORITY: u8 = 10;
const HOUR_MS: i64 = 3_600_000;
const LEFT_CHILD_END: &str = "8000000000000000";

fn moved_start_sweep(enabled: bool) -> EnqueueTimeIndexBackfillConfig {
    EnqueueTimeIndexBackfillConfig {
        enabled,
        status_index: true,
        metadata_index: true,
        moved_start_list: true,
        batch_size: 2,
        pause_ms: 0,
    }
}

/// The sweep's settings with `moved_start_list` off: its target is version 3.
fn moved_start_setting_off() -> EnqueueTimeIndexBackfillConfig {
    EnqueueTimeIndexBackfillConfig {
        moved_start_list: false,
        ..moved_start_sweep(true)
    }
}

async fn open_shard_with_range(
    path: &std::path::Path,
    range: ShardRange,
    backfill: EnqueueTimeIndexBackfillConfig,
) -> Arc<JobStoreShard> {
    let cfg = DatabaseConfig {
        name: "test".to_string(),
        backend: Backend::Fs,
        path: path.to_string_lossy().to_string(),
        slatedb: Some(fast_flush_slatedb_settings()),
        enqueue_time_index_backfill: backfill,
        ..Default::default()
    };
    JobStoreShard::open(&cfg, MockGubernatorClient::new_arc(), None, range)
        .await
        .expect("open shard")
}

async fn open_shard_at(
    path: &std::path::Path,
    backfill: EnqueueTimeIndexBackfillConfig,
) -> Arc<JobStoreShard> {
    open_shard_with_range(path, ShardRange::full(), backfill).await
}

/// Enqueue `count` first attempts an hour out, a millisecond apart, with
/// ids `{prefix}-{i:03}`.
async fn enqueue_future(shard: &JobStoreShard, tenant: &str, prefix: &str, count: usize) {
    let start = now_ms() + HOUR_MS;
    for i in 0..count {
        shard
            .enqueue(
                tenant,
                Some(format!("{prefix}-{i:03}")),
                PRIORITY,
                start + i as i64,
                None,
                msgpack_payload(&serde_json::json!({ "i": i })),
                vec![],
                None,
                "default",
            )
            .await
            .expect("enqueue");
    }
}

/// A tenant with every kind of job the list cares about: expedited first
/// attempts (listed), future and due first attempts (not listed), and
/// running jobs (not listed). Returns the live-maintained list.
async fn seed(shard: &JobStoreShard, tenant: &str) -> Vec<MovedStartEntry> {
    enqueue_future(shard, tenant, "run", 3).await;
    for i in 0..3 {
        shard
            .expedite_job(tenant, &format!("run-{i:03}"))
            .await
            .expect("expedite");
    }
    let leased = dequeue_task_ids_until(shard, "worker", "default", 3).await;
    assert_eq!(leased.len(), 3);
    enqueue_future(shard, tenant, "future", 40).await;
    for i in (0..40).step_by(8) {
        shard
            .expedite_job(tenant, &format!("future-{i:03}"))
            .await
            .expect("expedite");
    }
    let listed = assert_moved_start_list_consistent(shard, tenant).await;
    assert_eq!(listed.len(), 5, "{listed:?}");
    listed
}

/// Delete a tenant's whole moved-start list, as on a shard whose statuses
/// were written by a binary that did not maintain it.
async fn strip_moved_start(db: &InstrumentedDb, tenant: &str) {
    for entry in moved_start_entries(db, tenant).await {
        db.delete(idx_moved_start_key(
            tenant,
            entry.priority,
            entry.enqueue_time_ms,
            &entry.job_id,
        ))
        .await
        .expect("delete entry");
    }
    assert!(moved_start_entries(db, tenant).await.is_empty());
}

/// Store a version-4 sweep checkpoint in the `MovedStart` pass, just after
/// `entry`'s `ScheduledFirst` key.
async fn plant_moved_start_checkpoint(db: &InstrumentedDb, entry: &MovedStartEntry) {
    let last_key = idx_status_enqueue_time_key(
        TENANT,
        ListingSegment::ScheduledFirst,
        PRIORITY,
        entry.enqueue_time_ms,
        &entry.job_id,
    );
    let checkpoint = serde_json::json!({
        "version": MOVED_START_LIST_VERSION,
        "pass": "MovedStart",
        "last_key": hex::encode(last_key),
        "rows_scanned": 0,
        "rows_written": 0,
    });
    db.put(
        enqueue_time_index_backfill_progress_key(),
        serde_json::to_vec(&checkpoint).expect("encode"),
    )
    .await
    .expect("plant checkpoint");
}

async fn marker_version(db: &InstrumentedDb) -> Option<Vec<u8>> {
    db.get(&enqueue_time_index_backfill_complete_key())
        .await
        .expect("get marker")
        .map(|v| v.to_vec())
}

/// A shard at version 3 starts at the version-4 passes: it writes the
/// missing entries, removes an entry for a running job and one for a job
/// that is gone, and corrects an entry whose value is stale, examining only
/// the moved-start candidates rather than every job.
#[silo::test]
async fn sweep_from_version_3_writes_missing_entries_and_removes_stale_ones() {
    let (_tmp, shard) = open_temp_shard().await;
    let expected = seed(&shard, TENANT).await;
    strip_moved_start(shard.db(), TENANT).await;

    let db = shard.db();
    let running = shard
        .get_job(TENANT, "run-000")
        .await
        .expect("get_job")
        .expect("exists");
    db.put(
        idx_moved_start_key(TENANT, PRIORITY, running.enqueue_time_ms(), "run-000"),
        StatusEnqueueTimeIndexValue {
            next_attempt_starts_after_ms: Some(1),
        }
        .encode(),
    )
    .await
    .expect("plant running entry");
    db.put(
        idx_moved_start_key(TENANT, PRIORITY, now_ms() + HOUR_MS, "ghost"),
        StatusEnqueueTimeIndexValue {
            next_attempt_starts_after_ms: Some(1),
        }
        .encode(),
    )
    .await
    .expect("plant orphan");
    let stale = &expected[0];
    db.put(
        idx_moved_start_key(TENANT, PRIORITY, stale.enqueue_time_ms, &stale.job_id),
        StatusEnqueueTimeIndexValue {
            next_attempt_starts_after_ms: stale.next_attempt_starts_after_ms.map(|n| n + 1),
        }
        .encode(),
    )
    .await
    .expect("plant stale value");

    shard
        .set_listing_index_version(METADATA_ENQUEUE_TIME_INDEX_VERSION)
        .await
        .expect("set marker");
    assert!(!shard.moved_start_list_complete());
    let result = shard
        .backfill_listing_index(MOVED_START_LIST_VERSION, 2, Duration::ZERO)
        .await
        .expect("backfill");
    assert!(result.complete, "{result:?}");
    assert!(shard.moved_start_list_complete());
    assert_eq!(
        marker_version(shard.db()).await,
        Some(vec![MOVED_START_LIST_VERSION])
    );
    assert_eq!(
        assert_moved_start_list_consistent(&shard, TENANT).await,
        expected
    );
    // 5 candidates in `ScheduledFirst`, then the 5 written entries and the
    // 2 planted ones in the moved-start list; the 43 jobs are not walked.
    assert_eq!(result.rows_scanned, 12, "{result:?}");
    // The first pass writes 4 entries and corrects 1; the second removes 2.
    assert_eq!(result.rows_written, 5 + 2, "{result:?}");

    // A second sweep to the same version is a no-op.
    let again = shard
        .backfill_listing_index(MOVED_START_LIST_VERSION, 2, Duration::ZERO)
        .await
        .expect("backfill");
    assert!(again.complete);
    assert_eq!(again.rows_scanned, 0);
}

/// A shard with no listing index runs every pass, from the jobs pass
/// through the moved-start passes, and ends with the same list.
#[silo::test]
async fn sweep_from_version_0_runs_every_pass_and_reaches_version_4() {
    let (_tmp, shard) = open_temp_shard().await;
    let expected = seed(&shard, TENANT).await;
    strip_moved_start(shard.db(), TENANT).await;
    assert_eq!(shard.listing_index_version(), 0);

    let result = shard
        .backfill_listing_index(MOVED_START_LIST_VERSION, 8, Duration::ZERO)
        .await
        .expect("backfill");
    assert!(result.complete, "{result:?}");
    assert!(
        result.rows_scanned >= 43,
        "the jobs pass walks every job: {result:?}"
    );
    assert_eq!(shard.listing_index_version(), MOVED_START_LIST_VERSION);
    assert_eq!(
        assert_moved_start_list_consistent(&shard, TENANT).await,
        expected
    );
}

/// The flag drives the background sweep at open to version 4.
#[silo::test]
async fn enabled_flag_drives_the_background_sweep_to_version_4() {
    let tmp = tempfile::tempdir().unwrap();
    let shard = open_shard_at(tmp.path(), Default::default()).await;
    let expected = seed(&shard, TENANT).await;
    strip_moved_start(shard.db(), TENANT).await;
    shard
        .set_listing_index_version(METADATA_ENQUEUE_TIME_INDEX_VERSION)
        .await
        .expect("set marker");
    shard.close().await.expect("close");

    let shard = open_shard_at(tmp.path(), moved_start_sweep(true)).await;
    poll_until(
        || async { shard.listing_index_version() },
        |v| *v == MOVED_START_LIST_VERSION,
        10_000,
    )
    .await;
    assert_eq!(shard.listing_index_version(), MOVED_START_LIST_VERSION);
    assert_eq!(
        assert_moved_start_list_consistent(&shard, TENANT).await,
        expected
    );
}

/// A split child's sweep lists only its own tenants; it seeks past the
/// tenant outside its range rather than writing entries for it.
#[silo::test]
async fn split_child_sweep_lists_only_in_range_tenants() {
    let tmp = tempfile::tempdir().unwrap();
    let parent = open_shard_at(tmp.path(), Default::default()).await;
    // Tenant hashes: zzz (6d85...) is inside [, 8000...), aaa (ae01...) is outside.
    for tenant in ["zzz", "aaa"] {
        enqueue_future(&parent, tenant, "future", 10).await;
        for i in [1, 4, 7] {
            parent
                .expedite_job(tenant, &format!("future-{i:03}"))
                .await
                .expect("expedite");
        }
    }
    let inside = assert_moved_start_list_consistent(&parent, "zzz").await;
    assert_eq!(inside.len(), 3);
    strip_moved_start(parent.db(), "zzz").await;
    strip_moved_start(parent.db(), "aaa").await;
    parent
        .set_listing_index_version(METADATA_ENQUEUE_TIME_INDEX_VERSION)
        .await
        .expect("set marker");
    parent.close().await.expect("close");

    let child = open_shard_with_range(
        tmp.path(),
        ShardRange::new("", LEFT_CHILD_END),
        Default::default(),
    )
    .await;
    let result = child
        .backfill_listing_index(MOVED_START_LIST_VERSION, 2, Duration::ZERO)
        .await
        .expect("backfill");
    assert!(result.complete, "{result:?}");
    assert_eq!(moved_start_entries(child.db(), "zzz").await, inside);
    assert!(
        moved_start_entries(child.db(), "aaa").await.is_empty(),
        "out-of-range tenants are left for the post-split cleanup"
    );
}

/// A sweep resumes just after its checkpoint's key: candidates before it are
/// not revisited and those after it are listed.
#[silo::test]
async fn sweep_resumes_after_its_checkpoint_in_the_moved_start_pass() {
    let (_tmp, shard) = open_temp_shard().await;
    let expected = seed_expedited(&shard).await;
    strip_moved_start(shard.db(), TENANT).await;
    shard
        .set_listing_index_version(METADATA_ENQUEUE_TIME_INDEX_VERSION)
        .await
        .expect("set marker");

    // Newest enqueue first: the checkpoint sits on the third entry.
    plant_moved_start_checkpoint(shard.db(), &expected[2]).await;

    let result = shard
        .backfill_listing_index(MOVED_START_LIST_VERSION, 2, Duration::ZERO)
        .await
        .expect("backfill");
    assert!(result.complete, "{result:?}");
    assert_eq!(
        moved_start_entries(shard.db(), TENANT).await,
        expected[3..].to_vec()
    );
}

/// Six expedited first attempts an hour out, with the list they call for.
async fn seed_expedited(shard: &JobStoreShard) -> Vec<MovedStartEntry> {
    enqueue_future(shard, TENANT, "job", 6).await;
    for i in 0..6 {
        shard
            .expedite_job(TENANT, &format!("job-{i:03}"))
            .await
            .expect("expedite");
    }
    let expected = assert_moved_start_list_consistent(shard, TENANT).await;
    assert_eq!(expected.len(), 6);
    expected
}

async fn wait_for_version(shard: &JobStoreShard, version: u8) {
    poll_until(
        || async { shard.listing_index_version() },
        |v| *v == version,
        10_000,
    )
    .await;
    assert_eq!(shard.listing_index_version(), version);
}

/// A version-4 shard opened with the setting off drops to version 3, so its
/// listings stop reading a list that an owner without the setting does not
/// vouch for. Opened with the setting on, it sweeps to version 4 again, and
/// the sweep restores the entries that went missing and removes the one that
/// was left behind while the setting was off.
#[silo::test]
async fn opening_with_the_setting_off_lowers_a_version_4_marker_until_the_next_sweep() {
    let tmp = tempfile::tempdir().unwrap();
    let shard = open_shard_at(tmp.path(), moved_start_sweep(true)).await;
    let expected = seed(&shard, TENANT).await;
    wait_for_version(&shard, MOVED_START_LIST_VERSION).await;
    shard.close().await.expect("close");

    let shard = open_shard_at(tmp.path(), moved_start_setting_off()).await;
    assert_eq!(
        shard.listing_index_version(),
        METADATA_ENQUEUE_TIME_INDEX_VERSION
    );
    assert!(!shard.moved_start_list_complete());
    assert_eq!(
        marker_version(shard.db()).await,
        Some(vec![METADATA_ENQUEUE_TIME_INDEX_VERSION])
    );
    strip_moved_start(shard.db(), TENANT).await;
    shard
        .db()
        .put(
            idx_moved_start_key(TENANT, PRIORITY, now_ms() + HOUR_MS, "ghost"),
            StatusEnqueueTimeIndexValue {
                next_attempt_starts_after_ms: Some(1),
            }
            .encode(),
        )
        .await
        .expect("plant orphan");
    shard.close().await.expect("close");

    let shard = open_shard_at(tmp.path(), moved_start_sweep(true)).await;
    wait_for_version(&shard, MOVED_START_LIST_VERSION).await;
    assert_eq!(
        assert_moved_start_list_consistent(&shard, TENANT).await,
        expected
    );
}

/// A version-4 sweep's checkpoint does not survive an open with the setting
/// off: entries before it can go missing while the list is not maintained,
/// so the next sweep to version 4 walks from the start.
#[silo::test]
async fn opening_with_the_setting_off_discards_a_version_4_checkpoint() {
    let tmp = tempfile::tempdir().unwrap();
    let shard = open_shard_at(tmp.path(), Default::default()).await;
    let expected = seed_expedited(&shard).await;
    strip_moved_start(shard.db(), TENANT).await;
    shard
        .set_listing_index_version(METADATA_ENQUEUE_TIME_INDEX_VERSION)
        .await
        .expect("set marker");
    plant_moved_start_checkpoint(shard.db(), &expected[2]).await;
    shard.close().await.expect("close");

    let shard = open_shard_at(tmp.path(), moved_start_setting_off()).await;
    assert_eq!(
        shard
            .db()
            .get(&enqueue_time_index_backfill_progress_key())
            .await
            .expect("get checkpoint"),
        None
    );
    shard.close().await.expect("close");

    let shard = open_shard_at(tmp.path(), moved_start_sweep(true)).await;
    wait_for_version(&shard, MOVED_START_LIST_VERSION).await;
    assert_eq!(
        assert_moved_start_list_consistent(&shard, TENANT).await,
        expected
    );
}
