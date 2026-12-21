// SPDX-License-Identifier: BUSL-1.1

//! Recovery point objective gap: the local WAL the archive does not hold yet.

use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTime};

use nodedb_wal::segment::SegmentMeta;

use super::cursor::ArchiveCursor;
use crate::control::metrics::SystemMetrics;

/// What a lost local disk costs right now.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RpoGap {
    /// Bytes of every local segment the archive does not hold, active included.
    pub unarchived_bytes: u64,
    /// Time since the lowest unarchived segment was created.
    pub age: Duration,
}

/// The gap over `segments`. An unrecovered archiver passes an empty cursor, so
/// every segment counts as unarchived.
pub fn rpo_gap(segments: &[SegmentMeta], cursor: &ArchiveCursor, now: SystemTime) -> RpoGap {
    let unarchived_bytes = segments
        .iter()
        .filter(|seg| !cursor.is_archived(seg.first_lsn))
        .map(|seg| seg.file_size)
        .sum();
    let age = segments
        .iter()
        .find(|seg| !cursor.is_archived(seg.first_lsn))
        .and_then(segment_birth)
        .and_then(|birth| now.duration_since(birth).ok())
        .unwrap_or_default();
    RpoGap {
        unarchived_bytes,
        age,
    }
}

/// Creation time of the segment file. Filesystems without a birth time fall
/// back to the last modification time, which understates the age.
fn segment_birth(seg: &SegmentMeta) -> Option<SystemTime> {
    let meta = std::fs::metadata(&seg.path).ok()?;
    meta.created().or_else(|_| meta.modified()).ok()
}

/// Publish `gap` to the `nodedb_wal_archive_rpo_gap_*` gauges.
pub fn publish_rpo_gap(metrics: &SystemMetrics, gap: RpoGap) {
    metrics
        .wal_archive_rpo_gap_bytes
        .store(gap.unarchived_bytes, Ordering::Relaxed);
    metrics
        .wal_archive_rpo_gap_seconds
        .store(gap.age.as_secs(), Ordering::Relaxed);
}

#[cfg(test)]
#[path = "rpo_tests.rs"]
mod tests;
