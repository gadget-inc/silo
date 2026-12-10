//! Drain rows: a copy of each non-terminal job's status and info rows, keyed
//! by tenant, enqueue time and job id (see [`crate::keys::drain_status_key`]
//! and [`crate::keys::drain_info_key`]).
//!
//! The rows stored under the job id ([`crate::keys::job_status_key`],
//! [`crate::keys::job_info_key`]) are the source of truth and every lookup
//! by id reads them. Job ids are unrelated to enqueue time, so the jobs a
//! backlog grants, dequeues and completes one after another sit at unrelated
//! places in that keyspace, and each read loads a different SST block and
//! often a different SST index. A backlog drains in enqueue order, so the
//! same jobs' drain rows are adjacent. The grant scanner, dequeue and
//! attempt completion know a job's enqueue time from the request, task or
//! lease row they are processing and read the drain rows instead.
//!
//! A drain row is written in the same batch as the row it copies and deleted
//! in the batch that makes the job terminal or deletes it, so a present
//! drain row equals the row under the job id. A missing drain row says
//! nothing: readers fall back to the row under the job id.
//!
//! That equality holds only while every owner of the shard writes drain
//! rows. [`DrainRowsGate`] records whether this owner writes them and
//! whether the shard's completion marker vouches for them; see
//! [`crate::settings::DrainRowsConfig`] for the rollout order.

use std::sync::atomic::{AtomicBool, Ordering};

use crate::keys::{drain_info_key, drain_status_key};

/// The enqueue time to look for a job's drain rows under, from the task or
/// request row being processed.
///
/// A row records its job's enqueue time when its writer knew it. For one
/// that does not, a first attempt's start time stands in: a first attempt
/// starts at its job's enqueue time unless the start was moved (an expedite,
/// a rate-limit backoff, an import with its own start time). A drain row's
/// key includes the job id, so a wrong time finds no row and the reader
/// falls back to the row under the job id.
pub fn drain_row_time(
    recorded_enqueue_time_ms: Option<i64>,
    attempt_number: u32,
    start_time_ms: i64,
) -> Option<i64> {
    recorded_enqueue_time_ms.or((attempt_number == 1).then_some(start_time_ms))
}

/// Whether a status or info write also writes the job's drain rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DrainRowWrites {
    Maintain,
    Skip,
}

/// Which of a job's two drain rows a read was for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DrainRow {
    Status,
    Info,
}

impl DrainRow {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Status => "status",
            Self::Info => "info",
        }
    }
}

/// Where a read that tried a drain row got its answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DrainReadSource {
    /// The drain row.
    DrainRow,
    /// The row under the job id: the drain row was missing, or a reader
    /// that only accepts a drain row which keeps its chain row current
    /// declined it.
    JobId,
}

impl DrainReadSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DrainRow => "drain_row",
            Self::JobId => "job_id",
        }
    }
}

/// One shard's drain row state: whether this owner maintains the rows, and
/// whether they may be read in place of the rows stored under the job id.
#[derive(Debug)]
pub struct DrainRowsGate {
    writes: AtomicBool,
    readable: AtomicBool,
}

impl Default for DrainRowsGate {
    fn default() -> Self {
        Self {
            writes: AtomicBool::new(false),
            readable: AtomicBool::new(false),
        }
    }
}

impl DrainRowsGate {
    pub fn writes(&self) -> DrainRowWrites {
        if self.writes.load(Ordering::Acquire) {
            DrainRowWrites::Maintain
        } else {
            DrainRowWrites::Skip
        }
    }

    /// Whether the shard's drain rows cover every non-terminal job and equal
    /// the rows stored under the job id.
    pub fn readable(&self) -> bool {
        self.readable.load(Ordering::Acquire)
    }

    pub(crate) fn set_writes(&self, writes: bool) {
        self.writes.store(writes, Ordering::Release);
    }

    pub(crate) fn set_readable(&self, readable: bool) {
        self.readable.store(readable, Ordering::Release);
    }

    /// The drain row to read a job's status from before the row under its
    /// id, when the rows are readable and the job's enqueue time is known.
    pub fn status_key(
        &self,
        tenant: &str,
        job_id: &str,
        job_enqueue_time_ms: Option<i64>,
    ) -> Option<Vec<u8>> {
        let enqueue_time_ms = job_enqueue_time_ms.filter(|_| self.readable())?;
        Some(drain_status_key(tenant, enqueue_time_ms, job_id))
    }

    /// The drain row to read a job's info from before the row under its id,
    /// when the rows are readable and the job's enqueue time is known.
    pub fn info_key(
        &self,
        tenant: &str,
        job_id: &str,
        job_enqueue_time_ms: Option<i64>,
    ) -> Option<Vec<u8>> {
        let enqueue_time_ms = job_enqueue_time_ms.filter(|_| self.readable())?;
        Some(drain_info_key(tenant, enqueue_time_ms, job_id))
    }
}
