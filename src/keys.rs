//! Binary key encoding for SlateDB using the storekey crate.
//!
//! This module provides lexicographically-sortable binary keys for the KV store. All keys use storekey's order-preserving encoding, ensuring that keys sort correctly when compared as byte strings.
//!
//! # Encoding Details
//!
//! - Strings use null-terminated escape encoding (embedded nulls are escaped)
//! - Integers use big-endian encoding for correct lexicographic ordering
//! - Tuples encode each field sequentially

use storekey::{decode, encode_vec};

use crate::job::{JobStatus, JobStatusKind, ListingSegment};

pub mod prefix {
    pub const JOB_INFO: u8 = 0x01;
    pub const JOB_STATUS: u8 = 0x02;
    pub const IDX_STATUS_TIME: u8 = 0x03;
    pub const IDX_METADATA: u8 = 0x04;
    pub const TASK: u8 = 0x05;
    pub const LEASE: u8 = 0x06;
    pub const ATTEMPT: u8 = 0x07;
    pub const CONCURRENCY_REQUEST: u8 = 0x08;
    pub const CONCURRENCY_HOLDER: u8 = 0x09;
    pub const JOB_CANCELLED: u8 = 0x0A;
    pub const FLOATING_LIMIT: u8 = 0x0B;
    pub const REFRESH_TASK: u8 = 0x0C;
    pub const IDX_ENQUEUE_TIME: u8 = 0x0D;
    pub const IDX_STATUS_ENQUEUE_TIME: u8 = 0x0E;
    pub const IDX_MOVED_START: u8 = 0x0F;
    pub const DRAIN_STATUS: u8 = 0x10;
    pub const DRAIN_INFO: u8 = 0x11;
    pub const COUNTER_TOTAL_JOBS: u8 = 0xF0;
    pub const COUNTER_COMPLETED_JOBS: u8 = 0xF1;
    pub const CLEANUP_PROGRESS: u8 = 0xF2;
    pub const CLEANUP_COMPLETE: u8 = 0xF3;
    pub const CLEANUP_STATUS: u8 = 0xF4;
    pub const SHARD_CREATED_AT: u8 = 0xF5;
    pub const CLEANUP_COMPLETED_AT: u8 = 0xF6;
    pub const COUNTER_CONCURRENCY_REQUESTERS: u8 = 0xF7;
    pub const COUNTER_TENANT_STATUS: u8 = 0xF8;
    pub const HOLDER_RECONCILE_BARRIER: u8 = 0xF9;
    pub const DRAIN_ROWS_BACKFILL_PROGRESS: u8 = 0xFA;
    pub const ENQUEUE_TIME_INDEX_BACKFILL_PROGRESS: u8 = 0xFB;
    pub const ENQUEUE_TIME_INDEX_BACKFILL_COMPLETE: u8 = 0xFC;
    pub const DRAIN_ROWS_COMPLETE: u8 = 0xFD;
}

/// Encode a key with its namespace prefix.
fn encode_with_prefix<T: storekey::Encode>(prefix: u8, data: &T) -> Vec<u8> {
    let mut buf = vec![prefix];
    let encoded = encode_vec(data).expect("storekey encoding should not fail for valid data");
    buf.extend(encoded);
    buf
}

/// The KV store key for a given job's info by id.
pub fn job_info_key(tenant: &str, job_id: &str) -> Vec<u8> {
    encode_with_prefix(prefix::JOB_INFO, &(tenant, job_id))
}

/// Prefix for scanning all jobs for a tenant.
pub fn job_info_prefix(tenant: &str) -> Vec<u8> {
    encode_with_prefix(prefix::JOB_INFO, &(tenant,))
}

/// Prefix for scanning all jobs across all tenants.
pub fn jobs_prefix() -> Vec<u8> {
    vec![prefix::JOB_INFO]
}

/// Parsed job info key components.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedJobInfoKey {
    pub tenant: String,
    pub job_id: String,
}

/// Parse a job info key back to its components.
pub fn parse_job_info_key(key: &[u8]) -> Option<ParsedJobInfoKey> {
    if key.first() != Some(&prefix::JOB_INFO) {
        return None;
    }
    let (tenant, job_id): (String, String) = decode(&key[1..]).ok()?;
    Some(ParsedJobInfoKey { tenant, job_id })
}

/// The KV store key for a given job's status.
pub fn job_status_key(tenant: &str, job_id: &str) -> Vec<u8> {
    encode_with_prefix(prefix::JOB_STATUS, &(tenant, job_id))
}

/// Prefix for scanning all status records for a tenant.
pub fn job_status_prefix(tenant: &str) -> Vec<u8> {
    encode_with_prefix(prefix::JOB_STATUS, &(tenant,))
}

/// Prefix for scanning all status records across all tenants.
pub fn jobs_status_prefix() -> Vec<u8> {
    vec![prefix::JOB_STATUS]
}

/// Parsed job status key components (same structure as job info).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedJobStatusKey {
    pub tenant: String,
    pub job_id: String,
}

/// Parse a job status key back to its components.
pub fn parse_job_status_key(key: &[u8]) -> Option<ParsedJobStatusKey> {
    if key.first() != Some(&prefix::JOB_STATUS) {
        return None;
    }
    let (tenant, job_id): (String, String) = decode(&key[1..]).ok()?;
    Some(ParsedJobStatusKey { tenant, job_id })
}

/// Index: time-ordered by status, newest-first using inverted timestamp.
pub fn idx_status_time_key(
    tenant: &str,
    status: &str,
    changed_at_ms: i64,
    job_id: &str,
) -> Vec<u8> {
    let inv: u64 = u64::MAX - (changed_at_ms.max(0) as u64);
    encode_with_prefix(prefix::IDX_STATUS_TIME, &(tenant, status, inv, job_id))
}

/// Prefix for scanning status index for a tenant and status.
pub fn idx_status_time_prefix(tenant: &str, status: &str) -> Vec<u8> {
    encode_with_prefix(prefix::IDX_STATUS_TIME, &(tenant, status))
}

/// Prefix for scanning status index for a tenant, status, and time bound.
/// Used to construct range scan boundaries for waiting/future-scheduled queries.
pub fn idx_status_time_prefix_with_time(
    tenant: &str,
    status: &str,
    inverted_timestamp: u64,
) -> Vec<u8> {
    encode_with_prefix(
        prefix::IDX_STATUS_TIME,
        &(tenant, status, inverted_timestamp),
    )
}

/// Prefix for scanning all status/time index entries for a single tenant (all statuses).
pub fn idx_status_time_tenant_prefix(tenant: &str) -> Vec<u8> {
    encode_with_prefix(prefix::IDX_STATUS_TIME, &(tenant,))
}

/// Prefix for scanning all status index entries (cross-tenant).
pub fn idx_status_time_all_prefix() -> Vec<u8> {
    vec![prefix::IDX_STATUS_TIME]
}

/// Parsed status/time index key components.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedStatusTimeIndexKey {
    pub tenant: String,
    pub status: String,
    pub inverted_timestamp: u64,
    pub job_id: String,
}

impl ParsedStatusTimeIndexKey {
    /// Get the original timestamp from the inverted value.
    pub fn changed_at_ms(&self) -> i64 {
        (u64::MAX - self.inverted_timestamp) as i64
    }
}

/// Parse a status/time index key back to its components.
pub fn parse_status_time_index_key(key: &[u8]) -> Option<ParsedStatusTimeIndexKey> {
    if key.first() != Some(&prefix::IDX_STATUS_TIME) {
        return None;
    }
    let (tenant, status, inverted_timestamp, job_id): (String, String, u64, String) =
        decode(&key[1..]).ok()?;
    Some(ParsedStatusTimeIndexKey {
        tenant,
        status,
        inverted_timestamp,
        job_id,
    })
}

/// For Scheduled statuses, returns next_attempt_starts_after_ms for index keying.
/// For all other statuses, returns changed_at_ms.
/// This allows the status/time index to order Scheduled jobs by their start time,
/// enabling efficient range scans to split waiting vs future-scheduled jobs.
pub fn status_index_timestamp(status: &JobStatus) -> i64 {
    if status.kind == JobStatusKind::Scheduled {
        status
            .next_attempt_starts_after_ms
            .unwrap_or(status.changed_at_ms)
    } else {
        status.changed_at_ms
    }
}

/// Map an `i64` onto `u64` preserving order over the whole range, then
/// reverse it, so that ascending byte order of the result equals descending
/// `enqueue_time_ms`. Unlike the status/time index this does not clamp at
/// zero: enqueue stores the caller's raw `start_at_ms`, which can be negative.
pub fn invert_enqueue_time(enqueue_time_ms: i64) -> u64 {
    u64::MAX - ((enqueue_time_ms as u64) ^ (1u64 << 63))
}

fn uninvert_enqueue_time(inverted: u64) -> i64 {
    ((u64::MAX - inverted) ^ (1u64 << 63)) as i64
}

/// Index: a tenant's jobs ordered by `enqueue_time_ms` descending, then job id
/// ascending. Written once at job creation; the value is empty.
pub fn idx_enqueue_time_key(tenant: &str, enqueue_time_ms: i64, job_id: &str) -> Vec<u8> {
    encode_with_prefix(
        prefix::IDX_ENQUEUE_TIME,
        &(tenant, invert_enqueue_time(enqueue_time_ms), job_id),
    )
}

/// Prefix for scanning a tenant's enqueue-time index newest-first.
pub fn idx_enqueue_time_tenant_prefix(tenant: &str) -> Vec<u8> {
    encode_with_prefix(prefix::IDX_ENQUEUE_TIME, &(tenant,))
}

/// Parsed enqueue-time index key components.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedEnqueueTimeIndexKey {
    pub tenant: String,
    pub inverted_enqueue_time: u64,
    pub job_id: String,
}

impl ParsedEnqueueTimeIndexKey {
    /// Get the original enqueue time from the inverted value.
    pub fn enqueue_time_ms(&self) -> i64 {
        uninvert_enqueue_time(self.inverted_enqueue_time)
    }
}

/// Parse an enqueue-time index key back to its components.
pub fn parse_enqueue_time_index_key(key: &[u8]) -> Option<ParsedEnqueueTimeIndexKey> {
    if key.first() != Some(&prefix::IDX_ENQUEUE_TIME) {
        return None;
    }
    let (tenant, inverted_enqueue_time, job_id): (String, u64, String) = decode(&key[1..]).ok()?;
    Some(ParsedEnqueueTimeIndexKey {
        tenant,
        inverted_enqueue_time,
        job_id,
    })
}

/// Index: a tenant's jobs by listing segment and priority, each arm ordered
/// by `enqueue_time_ms` descending, then job id ascending. A job has one
/// entry, in the segment of its stored status; the value is a
/// [`StatusEnqueueTimeIndexValue`].
pub fn idx_status_enqueue_time_key(
    tenant: &str,
    segment: ListingSegment,
    priority: u8,
    enqueue_time_ms: i64,
    job_id: &str,
) -> Vec<u8> {
    encode_with_prefix(
        prefix::IDX_STATUS_ENQUEUE_TIME,
        &(
            tenant,
            segment.as_u8(),
            priority,
            invert_enqueue_time(enqueue_time_ms),
            job_id,
        ),
    )
}

/// Prefix covering every segment of a tenant's status-segmented index.
pub fn idx_status_enqueue_time_tenant_prefix(tenant: &str) -> Vec<u8> {
    encode_with_prefix(prefix::IDX_STATUS_ENQUEUE_TIME, &(tenant,))
}

/// Prefix covering every priority arm of one segment.
pub fn idx_status_enqueue_time_segment_prefix(tenant: &str, segment: ListingSegment) -> Vec<u8> {
    encode_with_prefix(prefix::IDX_STATUS_ENQUEUE_TIME, &(tenant, segment.as_u8()))
}

/// Prefix covering one `(segment, priority)` arm, newest enqueue first.
pub fn idx_status_enqueue_time_priority_prefix(
    tenant: &str,
    segment: ListingSegment,
    priority: u8,
) -> Vec<u8> {
    encode_with_prefix(
        prefix::IDX_STATUS_ENQUEUE_TIME,
        &(tenant, segment.as_u8(), priority),
    )
}

/// The first key of one `(segment, priority)` arm whose enqueue time is at
/// or before `enqueue_time_ms`. Keys of the arm sort below it exactly when
/// their enqueue time is later, so it splits the arm into the jobs enqueued
/// after `enqueue_time_ms` and the rest.
pub fn idx_status_enqueue_time_priority_time_bound(
    tenant: &str,
    segment: ListingSegment,
    priority: u8,
    enqueue_time_ms: i64,
) -> Vec<u8> {
    encode_with_prefix(
        prefix::IDX_STATUS_ENQUEUE_TIME,
        &(
            tenant,
            segment.as_u8(),
            priority,
            invert_enqueue_time(enqueue_time_ms),
        ),
    )
}

/// The job's key in every segment, in [`ListingSegment::ALL`] order. Enqueue
/// time and priority are fixed per job, so these are the only keys the job
/// can ever occupy.
pub fn idx_status_enqueue_time_candidate_keys(
    tenant: &str,
    priority: u8,
    enqueue_time_ms: i64,
    job_id: &str,
) -> [Vec<u8>; 6] {
    ListingSegment::ALL.map(|segment| {
        idx_status_enqueue_time_key(tenant, segment, priority, enqueue_time_ms, job_id)
    })
}

/// Parsed status-segmented enqueue-time index key components.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedStatusEnqueueTimeIndexKey {
    pub tenant: String,
    pub segment: ListingSegment,
    pub priority: u8,
    pub inverted_enqueue_time: u64,
    pub job_id: String,
}

impl ParsedStatusEnqueueTimeIndexKey {
    /// Get the original enqueue time from the inverted value.
    pub fn enqueue_time_ms(&self) -> i64 {
        uninvert_enqueue_time(self.inverted_enqueue_time)
    }
}

/// Parse a status-segmented enqueue-time index key back to its components.
pub fn parse_status_enqueue_time_index_key(key: &[u8]) -> Option<ParsedStatusEnqueueTimeIndexKey> {
    if key.first() != Some(&prefix::IDX_STATUS_ENQUEUE_TIME) {
        return None;
    }
    let (tenant, segment, priority, inverted_enqueue_time, job_id): (String, u8, u8, u64, String) =
        decode(&key[1..]).ok()?;
    Some(ParsedStatusEnqueueTimeIndexKey {
        tenant,
        segment: ListingSegment::from_u8(segment)?,
        priority,
        inverted_enqueue_time,
        job_id,
    })
}

/// The value stored under a status-segmented enqueue-time index key: the
/// status record's next-attempt time, present only for the two Scheduled
/// segments. Encoded as empty when absent, else eight big-endian bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StatusEnqueueTimeIndexValue {
    pub next_attempt_starts_after_ms: Option<i64>,
}

impl StatusEnqueueTimeIndexValue {
    /// The value a job with `status` lists under: its next-attempt time for
    /// a Scheduled status, absent otherwise.
    pub fn for_status(status: &JobStatus) -> Self {
        Self {
            next_attempt_starts_after_ms: (status.kind == JobStatusKind::Scheduled)
                .then_some(status.next_attempt_starts_after_ms)
                .flatten(),
        }
    }

    pub fn encode(self) -> Vec<u8> {
        self.next_attempt_starts_after_ms
            .map(|ms| ms.to_be_bytes().to_vec())
            .unwrap_or_default()
    }

    pub fn decode(value: &[u8]) -> Option<Self> {
        let next_attempt_starts_after_ms = match value {
            [] => None,
            bytes => Some(i64::from_be_bytes(bytes.try_into().ok()?)),
        };
        Some(Self {
            next_attempt_starts_after_ms,
        })
    }
}

/// Index, the "moved-start list": first-attempt Scheduled jobs whose next
/// attempt is not at their enqueue time, keyed like their `ScheduledFirst`
/// entry in the status-segmented index (priority, then enqueue time
/// descending, then id) without the segment. The value is a
/// [`StatusEnqueueTimeIndexValue`] carrying the next-attempt time.
///
/// A first attempt normally starts at its enqueue time, so the enqueue time
/// that orders the `ScheduledFirst` segment also says whether the job is
/// due. A listing split at a moment reads that segment from one side of the
/// moment and adds the listed jobs from the other side, instead of walking
/// the whole segment. Membership follows [`moved_start_listed`].
pub fn idx_moved_start_key(
    tenant: &str,
    priority: u8,
    enqueue_time_ms: i64,
    job_id: &str,
) -> Vec<u8> {
    encode_with_prefix(
        prefix::IDX_MOVED_START,
        &(
            tenant,
            priority,
            invert_enqueue_time(enqueue_time_ms),
            job_id,
        ),
    )
}

/// Prefix covering a tenant's moved-start list.
pub fn idx_moved_start_tenant_prefix(tenant: &str) -> Vec<u8> {
    encode_with_prefix(prefix::IDX_MOVED_START, &(tenant,))
}

/// Prefix covering one priority of a tenant's moved-start list, newest
/// enqueue first.
pub fn idx_moved_start_priority_prefix(tenant: &str, priority: u8) -> Vec<u8> {
    encode_with_prefix(prefix::IDX_MOVED_START, &(tenant, priority))
}

/// The first moved-start key at `priority` whose enqueue time is at or
/// before `enqueue_time_ms`; see
/// [`idx_status_enqueue_time_priority_time_bound`].
pub fn idx_moved_start_priority_time_bound(
    tenant: &str,
    priority: u8,
    enqueue_time_ms: i64,
) -> Vec<u8> {
    encode_with_prefix(
        prefix::IDX_MOVED_START,
        &(tenant, priority, invert_enqueue_time(enqueue_time_ms)),
    )
}

/// Parsed moved-start list key components.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedMovedStartKey {
    pub tenant: String,
    pub priority: u8,
    pub inverted_enqueue_time: u64,
    pub job_id: String,
}

impl ParsedMovedStartKey {
    /// Get the original enqueue time from the inverted value.
    pub fn enqueue_time_ms(&self) -> i64 {
        uninvert_enqueue_time(self.inverted_enqueue_time)
    }
}

/// Parse a moved-start list key back to its components.
pub fn parse_moved_start_key(key: &[u8]) -> Option<ParsedMovedStartKey> {
    if key.first() != Some(&prefix::IDX_MOVED_START) {
        return None;
    }
    let (tenant, priority, inverted_enqueue_time, job_id): (String, u8, u64, String) =
        decode(&key[1..]).ok()?;
    Some(ParsedMovedStartKey {
        tenant,
        priority,
        inverted_enqueue_time,
        job_id,
    })
}

/// Whether a job enqueued at `enqueue_time_ms` with `status` can belong on
/// the moved-start list at any moment: a first-attempt Scheduled status
/// whose next attempt is not at the enqueue time. A status this rejects
/// never has an entry, so a write replacing one deletes nothing.
pub fn moved_start_candidate(status: &JobStatus, enqueue_time_ms: i64) -> bool {
    status.kind == JobStatusKind::Scheduled
        && ListingSegment::from_status(status) == ListingSegment::ScheduledFirst
        && status.next_attempt_starts_after_ms != Some(enqueue_time_ms)
}

/// Whether a job enqueued at `enqueue_time_ms` gets a moved-start entry
/// when `status` is written at `now_ms`: a candidate whose enqueue time and
/// next attempt can still fall on opposite sides of some moment at or after
/// `now_ms`. A Scheduled status with no next-attempt time reads as due, so
/// it qualifies while its enqueue time is later than `now_ms`.
///
/// A candidate whose two times are both at or before `now_ms` never
/// qualifies: from then on both say the job is due, so the enqueue time
/// already places it on the due side. An enqueue with a start time at or
/// below zero (enqueue time as given, next attempt at the write time) is
/// such a job, so immediate enqueues never grow the list.
pub fn moved_start_listed(status: &JobStatus, enqueue_time_ms: i64, now_ms: i64) -> bool {
    if !moved_start_candidate(status, enqueue_time_ms) {
        return false;
    }
    match status.next_attempt_starts_after_ms {
        None => enqueue_time_ms > now_ms,
        Some(next) => next.max(enqueue_time_ms) > now_ms,
    }
}

/// Order-preserving encoding of an enqueue time: ascending byte order of the
/// result equals ascending `enqueue_time_ms`, negative values included.
fn ordered_enqueue_time(enqueue_time_ms: i64) -> u64 {
    (enqueue_time_ms as u64) ^ (1u64 << 63)
}

fn unordered_enqueue_time(ordered: u64) -> i64 {
    (ordered ^ (1u64 << 63)) as i64
}

/// Drain row: a non-terminal job's status record, keyed by tenant, enqueue
/// time ascending, then job id. The value is the same encoded `JobStatus`
/// stored under [`job_status_key`].
///
/// A backlog drains in enqueue order, so the jobs granted, dequeued and
/// completed one after another have adjacent drain rows. A reader that knows
/// a job's enqueue time reads its status here instead of under the job id.
/// The row exists while the job is Scheduled or Running.
pub fn drain_status_key(tenant: &str, enqueue_time_ms: i64, job_id: &str) -> Vec<u8> {
    encode_with_prefix(
        prefix::DRAIN_STATUS,
        &(tenant, ordered_enqueue_time(enqueue_time_ms), job_id),
    )
}

/// Drain row: a non-terminal job's `JobInfo`, keyed like [`drain_status_key`].
/// The value is the same encoded `JobInfo` stored under [`job_info_key`].
pub fn drain_info_key(tenant: &str, enqueue_time_ms: i64, job_id: &str) -> Vec<u8> {
    encode_with_prefix(
        prefix::DRAIN_INFO,
        &(tenant, ordered_enqueue_time(enqueue_time_ms), job_id),
    )
}

/// Prefix covering every tenant's rows of one drain row family
/// ([`prefix::DRAIN_STATUS`] or [`prefix::DRAIN_INFO`]).
pub fn drain_rows_prefix(family: u8) -> Vec<u8> {
    vec![family]
}

/// Parsed drain row key components, for either family.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedDrainRowKey {
    pub tenant: String,
    pub enqueue_time_ms: i64,
    pub job_id: String,
}

/// Parse a key of the given drain row family back to its components.
pub fn parse_drain_row_key(family: u8, key: &[u8]) -> Option<ParsedDrainRowKey> {
    if key.first() != Some(&family) {
        return None;
    }
    let (tenant, ordered, job_id): (String, u64, String) = decode(&key[1..]).ok()?;
    Some(ParsedDrainRowKey {
        tenant,
        enqueue_time_ms: unordered_enqueue_time(ordered),
        job_id,
    })
}

/// Index: jobs by metadata key/value (unsorted within key/value). The value
/// is a [`MetadataIndexValue`].
pub fn idx_metadata_key(tenant: &str, key: &str, value: &str, job_id: &str) -> Vec<u8> {
    encode_with_prefix(prefix::IDX_METADATA, &(tenant, key, value, job_id))
}

/// The value stored under a metadata index key: the job's `enqueue_time_ms`,
/// so a metadata-filtered listing of ids and enqueue times is answered from
/// the index alone. Encoded as eight big-endian bytes; an entry written
/// before the listing index reached version 3 has an empty value and no
/// enqueue time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MetadataIndexValue {
    pub enqueue_time_ms: Option<i64>,
}

impl MetadataIndexValue {
    pub fn new(enqueue_time_ms: i64) -> Self {
        Self {
            enqueue_time_ms: Some(enqueue_time_ms),
        }
    }

    pub fn encode(self) -> Vec<u8> {
        self.enqueue_time_ms
            .map(|ms| ms.to_be_bytes().to_vec())
            .unwrap_or_default()
    }

    pub fn decode(value: &[u8]) -> Option<Self> {
        let enqueue_time_ms = match value {
            [] => None,
            bytes => Some(i64::from_be_bytes(bytes.try_into().ok()?)),
        };
        Some(Self { enqueue_time_ms })
    }
}

/// Prefix for scanning jobs by metadata key/value.
pub fn idx_metadata_prefix(tenant: &str, key: &str, value: &str) -> Vec<u8> {
    encode_with_prefix(prefix::IDX_METADATA, &(tenant, key, value))
}

/// Prefix for scanning jobs by metadata key only (all values for a given tenant + key).
/// Used as the end boundary for prefix scans over metadata values.
pub fn idx_metadata_key_only_prefix(tenant: &str, key: &str) -> Vec<u8> {
    encode_with_prefix(prefix::IDX_METADATA, &(tenant, key))
}

/// Prefix covering every metadata index entry of a tenant.
pub fn idx_metadata_tenant_prefix(tenant: &str) -> Vec<u8> {
    encode_with_prefix(prefix::IDX_METADATA, &(tenant,))
}

/// Parsed metadata index key components.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedMetadataIndexKey {
    pub tenant: String,
    pub key: String,
    pub value: String,
    pub job_id: String,
}

/// Parse a metadata index key back to its components.
pub fn parse_metadata_index_key(key: &[u8]) -> Option<ParsedMetadataIndexKey> {
    if key.first() != Some(&prefix::IDX_METADATA) {
        return None;
    }
    let (tenant, k, value, job_id): (String, String, String, String) = decode(&key[1..]).ok()?;
    Some(ParsedMetadataIndexKey {
        tenant,
        key: k,
        value,
        job_id,
    })
}

/// Construct the key for a task, ordered by task group then start time.
///
/// `epoch_ms` is a trailing write-time disambiguator that does NOT participate
/// in cross-job ordering (it sorts after every other field). It exists so a
/// chain rewrite can re-emit a task at the same logical `start_time_ms` without
/// colliding with the broker ack-tombstone left by the just-deleted prior key.
/// No reader reconstructs it — point lookups use [`task_key_lookup_prefix`].
pub fn task_key(
    task_group: &str,
    start_time_ms: i64,
    priority: u8,
    job_id: &str,
    attempt: u32,
    epoch_ms: i64,
) -> Vec<u8> {
    encode_with_prefix(
        prefix::TASK,
        &(
            task_group,
            start_time_ms.max(0) as u64,
            priority,
            job_id,
            attempt,
            epoch_ms.max(0) as u64,
        ),
    )
}

/// Prefix that uniquely identifies the at-most-one live task for a given
/// `(task_group, start_time_ms, priority, job_id, attempt)`, omitting the
/// trailing `epoch_ms`. Scanning `[P, end_bound(P))` yields that single task
/// regardless of which `epoch_ms` it carries — the lookup path for callers that
/// know a task's identity but not its (write-only) epoch.
pub fn task_key_lookup_prefix(
    task_group: &str,
    start_time_ms: i64,
    priority: u8,
    job_id: &str,
    attempt: u32,
) -> Vec<u8> {
    encode_with_prefix(
        prefix::TASK,
        &(
            task_group,
            start_time_ms.max(0) as u64,
            priority,
            job_id,
            attempt,
        ),
    )
}

/// Get the prefix for scanning all tasks in a specific task group.
pub fn task_group_prefix(task_group: &str) -> Vec<u8> {
    encode_with_prefix(prefix::TASK, &(task_group,))
}

/// Start key for scanning a task group's tasks whose `start_time_ms` is at
/// least the given time: a prefix of every [`task_key`] in the group with that
/// start time, sorting after every key with an earlier one.
pub fn task_group_time_prefix(task_group: &str, start_time_ms: i64) -> Vec<u8> {
    encode_with_prefix(prefix::TASK, &(task_group, start_time_ms.max(0) as u64))
}

/// Get the prefix for scanning all task groups.
pub fn tasks_prefix() -> Vec<u8> {
    vec![prefix::TASK]
}

/// Parsed task key components.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedTaskKey {
    pub task_group: String,
    pub start_time_ms: u64,
    pub priority: u8,
    pub job_id: String,
    pub attempt: u32,
    /// Write-time disambiguator; see [`task_key`]. Not part of task identity.
    pub epoch_ms: u64,
}

/// Parse a task key back to its components.
pub fn parse_task_key(key: &[u8]) -> Option<ParsedTaskKey> {
    if key.first() != Some(&prefix::TASK) {
        return None;
    }
    let (task_group, start_time_ms, priority, job_id, attempt, epoch_ms): (
        String,
        u64,
        u8,
        String,
        u32,
        u64,
    ) = decode(&key[1..]).ok()?;
    Some(ParsedTaskKey {
        task_group,
        start_time_ms,
        priority,
        job_id,
        attempt,
        epoch_ms,
    })
}

/// Construct the key for a leased task by task id.
pub fn leased_task_key(task_id: &str) -> Vec<u8> {
    encode_with_prefix(prefix::LEASE, &(task_id,))
}

/// Prefix for scanning all lease keys.
pub fn leases_prefix() -> Vec<u8> {
    vec![prefix::LEASE]
}

/// Parsed lease key components.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedLeaseKey {
    pub task_id: String,
}

/// Parse a lease key back to its components.
pub fn parse_lease_key(key: &[u8]) -> Option<ParsedLeaseKey> {
    if key.first() != Some(&prefix::LEASE) {
        return None;
    }
    let (task_id,): (String,) = decode(&key[1..]).ok()?;
    Some(ParsedLeaseKey { task_id })
}

/// Construct the key for an attempt record.
pub fn attempt_key(tenant: &str, job_id: &str, attempt: u32) -> Vec<u8> {
    encode_with_prefix(prefix::ATTEMPT, &(tenant, job_id, attempt))
}

/// Construct the prefix for scanning all attempts of a job.
pub fn attempt_prefix(tenant: &str, job_id: &str) -> Vec<u8> {
    encode_with_prefix(prefix::ATTEMPT, &(tenant, job_id))
}

/// Parsed attempt key components.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedAttemptKey {
    pub tenant: String,
    pub job_id: String,
    pub attempt: u32,
}

/// Parse an attempt key back to its components.
pub fn parse_attempt_key(key: &[u8]) -> Option<ParsedAttemptKey> {
    if key.first() != Some(&prefix::ATTEMPT) {
        return None;
    }
    let (tenant, job_id, attempt): (String, String, u32) = decode(&key[1..]).ok()?;
    Some(ParsedAttemptKey {
        tenant,
        job_id,
        attempt,
    })
}

/// Bits of a concurrency request key's ordering field that hold the start
/// time. The byte above them holds the row's band.
const CONCURRENCY_REQUEST_START_MASK: u64 = (1 << 56) - 1;

/// The ordering field of a priority-ordered request key: the priority in the
/// top byte, the start time in the low 56 bits.
fn concurrency_request_order_field(priority: u8, start_time_ms: i64) -> u64 {
    ((priority as u64) << 56) | concurrency_request_start_field(start_time_ms)
}

/// The ordering field of a start-time-ordered request key: the start time in
/// the low 56 bits under a zero top byte.
fn concurrency_request_start_field(start_time_ms: i64) -> u64 {
    (start_time_ms.max(0) as u64).min(CONCURRENCY_REQUEST_START_MASK)
}

/// Concurrency request queue key, priority-ordered.
/// Ordered by priority (lower = higher), then start time (when job should run), then (job_id, attempt_number, suffix).
/// The composed request_id used downstream is `{job_id}:{attempt_number}:{suffix}`.
///
/// The `u64` after the queue is the ordering field: the priority in its top
/// byte (the row's band) and the start time in its low 56 bits. The priority
/// byte after it is the same value for every row of a band above 0.
///
/// Uses nested tuples to encode 7 fields (storekey supports tuples up to 6 elements).
/// Since storekey encodes tuple elements sequentially, the nested encoding is byte-identical
/// to a flat 7-element encoding.
pub fn concurrency_request_key(
    tenant: &str,
    queue: &str,
    start_time_ms: i64,
    priority: u8,
    job_id: &str,
    attempt_number: u32,
    suffix: &str,
) -> Vec<u8> {
    encode_with_prefix(
        prefix::CONCURRENCY_REQUEST,
        &(
            (
                tenant,
                queue,
                concurrency_request_order_field(priority, start_time_ms),
                priority,
            ),
            (job_id, attempt_number, suffix),
        ),
    )
}

/// Concurrency request queue key, start-time-ordered.
/// Ordered by start time, then priority, then (job_id, attempt_number, suffix).
///
/// Same shape as [`concurrency_request_key`] with a zero top byte in the
/// ordering field, so every such row is in band 0 whatever its priority. The
/// two encodings are byte-identical at priority 0.
pub fn concurrency_request_key_start_time_first(
    tenant: &str,
    queue: &str,
    start_time_ms: i64,
    priority: u8,
    job_id: &str,
    attempt_number: u32,
    suffix: &str,
) -> Vec<u8> {
    encode_with_prefix(
        prefix::CONCURRENCY_REQUEST,
        &(
            (
                tenant,
                queue,
                concurrency_request_start_field(start_time_ms),
                priority,
            ),
            (job_id, attempt_number, suffix),
        ),
    )
}

/// First key of `band` in a queue's request rows: every row of the band sorts
/// at or after it, every row of a lower band before it.
pub fn concurrency_request_band_start(tenant: &str, queue: &str, band: u8) -> Vec<u8> {
    encode_with_prefix(
        prefix::CONCURRENCY_REQUEST,
        &(tenant, queue, (band as u64) << 56),
    )
}

/// First key of `band` at `start_time_ms` in the queue whose request prefix
/// ([`concurrency_request_prefix`]) is `queue_prefix`: every row of a lower
/// band, and every row of the band with an earlier start time, sorts before
/// it.
pub fn concurrency_request_order_start(
    queue_prefix: &[u8],
    band: u8,
    start_time_ms: i64,
) -> Vec<u8> {
    let order = ((band as u64) << 56) | concurrency_request_start_field(start_time_ms);
    let mut key = Vec::with_capacity(queue_prefix.len() + 8);
    key.extend_from_slice(queue_prefix);
    key.extend_from_slice(&order.to_be_bytes());
    key
}

/// Band and start time of a request key, read from its ordering field alone.
/// `prefix_len` is the length of the key's queue prefix
/// ([`concurrency_request_prefix`]). `None` when the key is too short to
/// hold an ordering field.
pub fn concurrency_request_key_order(key: &[u8], prefix_len: usize) -> Option<(u8, u64)> {
    let field: [u8; 8] = key
        .get(prefix_len..prefix_len.checked_add(8)?)?
        .try_into()
        .ok()?;
    let order = u64::from_be_bytes(field);
    Some(((order >> 56) as u8, order & CONCURRENCY_REQUEST_START_MASK))
}

/// Prefix for scanning all requests for a tenant/queue.
pub fn concurrency_request_prefix(tenant: &str, queue: &str) -> Vec<u8> {
    encode_with_prefix(prefix::CONCURRENCY_REQUEST, &(tenant, queue))
}

/// Prefix for scanning all requests for a tenant.
pub fn concurrency_request_tenant_prefix(tenant: &str) -> Vec<u8> {
    encode_with_prefix(prefix::CONCURRENCY_REQUEST, &(tenant,))
}

/// Prefix for scanning a specific job's priority-ordered concurrency requests within a (tenant, queue, priority, start_time) bucket.
/// Enables narrow O(1) prefix scan instead of scanning the entire queue.
pub fn concurrency_request_job_prefix(
    tenant: &str,
    queue: &str,
    start_time_ms: i64,
    priority: u8,
    job_id: &str,
    attempt_number: u32,
) -> Vec<u8> {
    encode_with_prefix(
        prefix::CONCURRENCY_REQUEST,
        &(
            tenant,
            queue,
            concurrency_request_order_field(priority, start_time_ms),
            priority,
            job_id,
            attempt_number,
        ),
    )
}

/// Prefix for scanning a specific job's start-time-ordered concurrency
/// requests. Equal to [`concurrency_request_job_prefix`] at priority 0.
pub fn concurrency_request_job_prefix_start_time_first(
    tenant: &str,
    queue: &str,
    start_time_ms: i64,
    priority: u8,
    job_id: &str,
    attempt_number: u32,
) -> Vec<u8> {
    encode_with_prefix(
        prefix::CONCURRENCY_REQUEST,
        &(
            tenant,
            queue,
            concurrency_request_start_field(start_time_ms),
            priority,
            job_id,
            attempt_number,
        ),
    )
}

/// Prefix for scanning all concurrency requests (cross-tenant).
pub fn concurrency_requests_prefix() -> Vec<u8> {
    vec![prefix::CONCURRENCY_REQUEST]
}

/// Parsed concurrency request key components.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedConcurrencyRequestKey {
    pub tenant: String,
    pub queue: String,
    /// Top byte of the key's ordering field. Rows of a queue sort by band,
    /// then start time. A priority-ordered row's band is its priority; a
    /// start-time-ordered row's band is 0.
    pub band: u8,
    pub start_time_ms: u64,
    pub priority: u8,
    pub job_id: String,
    pub attempt_number: u32,
    pub suffix: String,
}

impl ParsedConcurrencyRequestKey {
    /// Compose the request_id used downstream (holder keys, task IDs).
    pub fn request_id(&self) -> String {
        format!("{}:{}:{}", self.job_id, self.attempt_number, self.suffix)
    }
}

/// Parse a concurrency request key back to its components.
/// Decodes 7 fields using nested tuples (storekey supports tuples up to 6 elements,
/// but nested tuples encode identically to flat tuples since encoding is sequential).
#[allow(clippy::type_complexity)]
pub fn parse_concurrency_request_key(key: &[u8]) -> Option<ParsedConcurrencyRequestKey> {
    if key.first() != Some(&prefix::CONCURRENCY_REQUEST) {
        return None;
    }
    let ((tenant, queue, order_field, priority), (job_id, attempt_number, suffix)): (
        (String, String, u64, u8),
        (String, u32, String),
    ) = decode(&key[1..]).ok()?;
    Some(ParsedConcurrencyRequestKey {
        tenant,
        queue,
        band: (order_field >> 56) as u8,
        start_time_ms: order_field & CONCURRENCY_REQUEST_START_MASK,
        priority,
        job_id,
        attempt_number,
        suffix,
    })
}

/// Concurrency holders set key.
pub fn concurrency_holder_key(tenant: &str, queue: &str, task_id: &str) -> Vec<u8> {
    encode_with_prefix(prefix::CONCURRENCY_HOLDER, &(tenant, queue, task_id))
}

/// Prefix for scanning all holders (cross-tenant).
pub fn concurrency_holders_prefix() -> Vec<u8> {
    vec![prefix::CONCURRENCY_HOLDER]
}

/// Prefix for scanning all holders for a tenant.
pub fn concurrency_holders_tenant_prefix(tenant: &str) -> Vec<u8> {
    encode_with_prefix(prefix::CONCURRENCY_HOLDER, &(tenant,))
}

/// Prefix for scanning all holders for a tenant/queue.
pub fn concurrency_holders_queue_prefix(tenant: &str, queue: &str) -> Vec<u8> {
    encode_with_prefix(prefix::CONCURRENCY_HOLDER, &(tenant, queue))
}

/// Parsed concurrency holder key components.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedConcurrencyHolderKey {
    pub tenant: String,
    pub queue: String,
    pub task_id: String,
}

/// Parse a concurrency holder key back to its components.
pub fn parse_concurrency_holder_key(key: &[u8]) -> Option<ParsedConcurrencyHolderKey> {
    if key.first() != Some(&prefix::CONCURRENCY_HOLDER) {
        return None;
    }
    let (tenant, queue, task_id): (String, String, String) = decode(&key[1..]).ok()?;
    Some(ParsedConcurrencyHolderKey {
        tenant,
        queue,
        task_id,
    })
}

/// The KV store key for a job's cancellation flag.
/// Cancellation is stored separately from status to allow dequeue to blindly write Running without losing cancellation info.
pub fn job_cancelled_key(tenant: &str, job_id: &str) -> Vec<u8> {
    encode_with_prefix(prefix::JOB_CANCELLED, &(tenant, job_id))
}

/// Parsed job cancelled key components.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedJobCancelledKey {
    pub tenant: String,
    pub job_id: String,
}

/// Parse a job cancelled key back to its components.
pub fn parse_job_cancelled_key(key: &[u8]) -> Option<ParsedJobCancelledKey> {
    if key.first() != Some(&prefix::JOB_CANCELLED) {
        return None;
    }
    let (tenant, job_id): (String, String) = decode(&key[1..]).ok()?;
    Some(ParsedJobCancelledKey { tenant, job_id })
}

/// The KV store key for a floating concurrency limit's state.
/// Stores the current max concurrency, last refresh time, and refresh task status.
pub fn floating_limit_state_key(tenant: &str, queue_key: &str) -> Vec<u8> {
    encode_with_prefix(prefix::FLOATING_LIMIT, &(tenant, queue_key))
}

/// Parsed floating limit state key components.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedFloatingLimitKey {
    pub tenant: String,
    pub queue_key: String,
}

/// Parse a floating limit state key back to its components.
pub fn parse_floating_limit_key(key: &[u8]) -> Option<ParsedFloatingLimitKey> {
    if key.first() != Some(&prefix::FLOATING_LIMIT) {
        return None;
    }
    let (tenant, queue_key): (String, String) = decode(&key[1..]).ok()?;
    Some(ParsedFloatingLimitKey { tenant, queue_key })
}

/// The refresh index row for a floating queue's pending refresh task. One
/// row per queue per task group; a drain for `task_group` scans its prefix
/// and hands every claimable row to the polling worker, independent of the
/// group's job backlog in the task line.
pub fn refresh_task_key(task_group: &str, tenant: &str, queue_key: &str) -> Vec<u8> {
    encode_with_prefix(prefix::REFRESH_TASK, &(task_group, tenant, queue_key))
}

/// Prefix for scanning the refresh index rows of one task group.
pub fn refresh_task_group_prefix(task_group: &str) -> Vec<u8> {
    encode_with_prefix(prefix::REFRESH_TASK, &(task_group,))
}

/// Prefix for scanning the refresh index rows of one tenant within a task
/// group.
pub fn refresh_task_tenant_prefix(task_group: &str, tenant: &str) -> Vec<u8> {
    encode_with_prefix(prefix::REFRESH_TASK, &(task_group, tenant))
}

/// Prefix for scanning every refresh index row.
pub fn refresh_tasks_prefix() -> Vec<u8> {
    vec![prefix::REFRESH_TASK]
}

/// Parsed refresh index key components.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedRefreshTaskKey {
    pub task_group: String,
    pub tenant: String,
    pub queue_key: String,
}

/// Parse a refresh index key back to its components.
pub fn parse_refresh_task_key(key: &[u8]) -> Option<ParsedRefreshTaskKey> {
    if key.first() != Some(&prefix::REFRESH_TASK) {
        return None;
    }
    let (task_group, tenant, queue_key): (String, String, String) = decode(&key[1..]).ok()?;
    Some(ParsedRefreshTaskKey {
        task_group,
        tenant,
        queue_key,
    })
}

/// Key for the total jobs counter for this shard.
/// This counts all jobs that exist in the shard (not deleted).
pub fn shard_total_jobs_counter_key() -> Vec<u8> {
    vec![prefix::COUNTER_TOTAL_JOBS]
}

/// Key for the completed jobs counter for this shard.
/// This counts jobs that have reached a terminal state (Succeeded, Failed, or Cancelled).
pub fn shard_completed_jobs_counter_key() -> Vec<u8> {
    vec![prefix::COUNTER_COMPLETED_JOBS]
}

/// Key for storing cleanup progress checkpoint (for resumption after crash).
pub fn cleanup_progress_key() -> Vec<u8> {
    vec![prefix::CLEANUP_PROGRESS]
}

/// Key for storing cleanup completion marker.
pub fn cleanup_complete_key() -> Vec<u8> {
    vec![prefix::CLEANUP_COMPLETE]
}

/// Key for storing the authoritative cleanup status for this shard.
/// This is the source of truth for whether the shard needs cleanup work.
pub fn cleanup_status_key() -> Vec<u8> {
    vec![prefix::CLEANUP_STATUS]
}

/// Key for storing the timestamp (ms) when the shard was first created/initialized.
pub fn shard_created_at_key() -> Vec<u8> {
    vec![prefix::SHARD_CREATED_AT]
}

/// Key for storing the timestamp (ms) when cleanup completed for this shard.
/// Only set after a split cleanup finishes.
pub fn cleanup_completed_at_key() -> Vec<u8> {
    vec![prefix::CLEANUP_COMPLETED_AT]
}

/// Key for the enqueue-time index backfill sweep's progress checkpoint.
pub fn enqueue_time_index_backfill_progress_key() -> Vec<u8> {
    vec![prefix::ENQUEUE_TIME_INDEX_BACKFILL_PROGRESS]
}

/// Key for the marker recording that the enqueue-time index backfill sweep
/// has completed on this shard.
pub fn enqueue_time_index_backfill_complete_key() -> Vec<u8> {
    vec![prefix::ENQUEUE_TIME_INDEX_BACKFILL_COMPLETE]
}

/// Key for the drain row sweep's progress checkpoint.
pub fn drain_rows_backfill_progress_key() -> Vec<u8> {
    vec![prefix::DRAIN_ROWS_BACKFILL_PROGRESS]
}

/// Key for the marker recording that this shard's drain rows cover every
/// non-terminal job and match the rows stored under the job id.
pub fn drain_rows_complete_key() -> Vec<u8> {
    vec![prefix::DRAIN_ROWS_COMPLETE]
}

/// Key the holder reconciler overwrites before its point reads. SlateDB
/// applies batches from one writer loop in submission order, so once this
/// write is applied every batch submitted before it is visible to reads.
pub fn holder_reconcile_barrier_key() -> Vec<u8> {
    vec![prefix::HOLDER_RECONCILE_BARRIER]
}

/// Key for the per-queue concurrency requester counter.
/// Tracks the number of pending concurrency requests for a specific tenant/queue.
pub fn concurrency_requester_counter_key(tenant: &str, queue: &str) -> Vec<u8> {
    encode_with_prefix(prefix::COUNTER_CONCURRENCY_REQUESTERS, &(tenant, queue))
}

/// Prefix for scanning all concurrency requester counters for a specific tenant.
pub fn concurrency_requester_counter_tenant_prefix(tenant: &str) -> Vec<u8> {
    encode_with_prefix(prefix::COUNTER_CONCURRENCY_REQUESTERS, &(tenant,))
}

/// Parsed concurrency requester counter key components.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedConcurrencyRequesterCounterKey {
    pub tenant: String,
    pub queue: String,
}

/// Parse a concurrency requester counter key back to its components.
pub fn parse_concurrency_requester_counter_key(
    key: &[u8],
) -> Option<ParsedConcurrencyRequesterCounterKey> {
    if key.first() != Some(&prefix::COUNTER_CONCURRENCY_REQUESTERS) {
        return None;
    }
    let (tenant, queue): (String, String) = decode(&key[1..]).ok()?;
    Some(ParsedConcurrencyRequesterCounterKey { tenant, queue })
}

/// Construct a composite key for in-memory concurrency queue tracking.
/// Uses storekey encoding for collision-safe (tenant, queue) pairing.
pub fn concurrency_counts_key(tenant: &str, queue: &str) -> Vec<u8> {
    encode_vec(&(tenant, queue)).expect("storekey encoding should not fail")
}

/// Key for a per-tenant, per-status counter.
/// Tracks the number of jobs for each (tenant, status_kind) combination.
pub fn tenant_status_counter_key(tenant: &str, status_kind: &str) -> Vec<u8> {
    encode_with_prefix(prefix::COUNTER_TENANT_STATUS, &(tenant, status_kind))
}

/// Prefix for scanning all tenant status counters.
pub fn tenant_status_counter_prefix() -> Vec<u8> {
    vec![prefix::COUNTER_TENANT_STATUS]
}

/// Prefix for scanning all tenant status counters for a specific tenant.
pub fn tenant_status_counter_tenant_prefix(tenant: &str) -> Vec<u8> {
    encode_with_prefix(prefix::COUNTER_TENANT_STATUS, &(tenant,))
}

/// Parsed tenant status counter key components.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedTenantStatusCounterKey {
    pub tenant: String,
    pub status_kind: String,
}

/// Parse a tenant status counter key back to its components.
pub fn parse_tenant_status_counter_key(key: &[u8]) -> Option<ParsedTenantStatusCounterKey> {
    if key.first() != Some(&prefix::COUNTER_TENANT_STATUS) {
        return None;
    }
    let (tenant, status_kind): (String, String) = decode(&key[1..]).ok()?;
    Some(ParsedTenantStatusCounterKey {
        tenant,
        status_kind,
    })
}

/// Create an exclusive end bound for range scanning.
///
/// This computes the lexicographically smallest key that is greater than all keys starting with the given prefix. This is done by incrementing the prefix as if it were a big-endian integer, handling carry-over for 0xFF bytes.
///
/// Use this with the prefix functions to create a range like `prefix..end_bound(prefix)`.
///
/// Returns None if the prefix is all 0xFF bytes (no valid exclusive upper bound exists).
pub fn end_bound(prefix: &[u8]) -> Vec<u8> {
    // Find the rightmost byte that isn't 0xFF
    let mut end = prefix.to_vec();

    // Increment from the right, handling overflow
    while let Some(last) = end.pop() {
        if last < 0xFF {
            // Found a byte we can increment
            end.push(last + 1);
            return end;
        }
        // last was 0xFF, continue to next byte (carry)
    }

    // All bytes were 0xFF - append 0xFF to create an upper bound
    // This handles the edge case where prefix is all 0xFF bytes.
    // In this case, we return prefix + [0xFF] as a fallback.
    let mut fallback = prefix.to_vec();
    fallback.push(0xFF);
    fallback
}
