// SPDX-License-Identifier: BUSL-1.1

//! The rule a cluster restore splits one node's WAL with.
//!
//! A record that carries a commit HLC belongs to a write, or to the apply of
//! a stamped metadata entry. It is kept when that HLC is below the point's
//! watermark: the same rule decides the metadata entry itself. A record
//! with commit HLC `0` carries no clock at all (a checkpoint, a tombstone, a
//! surrogate bind). It is kept when it lies before this node's record of its
//! vShard's group at the point, in WAL order: the barrier of that group
//! applied there. A vShard no recorded group homes takes the metadata
//! group's record as its barrier.
//!
//! Time anchors, write-abort markers and surrogate reservations are kept
//! whatever their place, and never move the target: an anchor states when a
//! batch committed, a marker refuses a write whatever the target, and the
//! cut appends the highest reservation.

use std::collections::HashMap;

use nodedb_wal::record::{RecordHeader, RecordType};

use super::error::RestoreError;
use super::segment::{Frames, advance};

/// How a cluster restore splits one node's WAL.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CutRule {
    /// The point's watermark HLC.
    pub watermark: u64,
    /// LSN of this node's record of each vShard's group at the point.
    pub vshard_barrier: HashMap<u32, u64>,
    /// LSN of this node's record of the metadata group at the point.
    pub node_barrier: u64,
    /// The group each vShard homed at the point.
    pub vshard_group: HashMap<u32, u64>,
}

impl CutRule {
    /// Whether the restore keeps the record `header`. `None` for a record it
    /// always keeps and that moves no target.
    pub fn keeps(&self, header: &RecordHeader) -> Option<bool> {
        let kind = RecordType::from_raw(header.logical_record_type());
        if matches!(
            kind,
            Some(RecordType::TimeAnchor | RecordType::WriteAborted | RecordType::SurrogateAlloc)
        ) {
            return None;
        }
        if header.commit_hlc != 0 {
            return Some(header.commit_hlc < self.watermark);
        }
        let barrier = self
            .vshard_barrier
            .get(&header.vshard_id)
            .copied()
            .unwrap_or(self.node_barrier);
        Some(header.lsn < barrier)
    }
}

/// What a walk of a segment found against a [`CutRule`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CutScan {
    /// Highest LSN of a record the restore keeps and that moves the target.
    pub max_kept: Option<u64>,
    /// Lowest LSN of a record the restore drops.
    pub first_dropped: Option<u64>,
    /// LSNs of the dropped records at or below the listing bound.
    pub dropped: Vec<u64>,
    /// Newest kept commit HLC of each `(group, tenant)`, over the records
    /// above the marks bound and at or below the listing bound.
    pub marks: HashMap<(u64, u64), u64>,
}

/// Walk `bytes` against `rule`. Dropped LSNs at or below `list_through` are
/// listed, and kept commit HLCs in `(marks_after, list_through]` feed the
/// tenant marks.
pub fn scan_cut(
    key: &str,
    bytes: &[u8],
    rule: &CutRule,
    list_through: u64,
    marks_after: u64,
) -> Result<CutScan, RestoreError> {
    let (_, mut frames) = Frames::open(bytes)?;
    let mut scan = CutScan::default();
    let mut last = None;
    for frame in frames.by_ref() {
        if frame.is_padding() {
            continue;
        }
        let header = &frame.header;
        let lsn = header.lsn;
        advance(key, &mut last, lsn)?;
        match rule.keeps(header) {
            None => {}
            Some(true) => {
                scan.max_kept = Some(lsn);
                if header.commit_hlc != 0
                    && lsn > marks_after
                    && lsn <= list_through
                    && let Some(group) = rule.vshard_group.get(&header.vshard_id)
                {
                    let mark = scan.marks.entry((*group, header.tenant_id)).or_insert(0);
                    *mark = (*mark).max(header.commit_hlc);
                }
            }
            Some(false) => {
                scan.first_dropped.get_or_insert(lsn);
                if lsn <= list_through {
                    scan.dropped.push(lsn);
                }
            }
        }
    }
    frames.finish(key)?;
    Ok(scan)
}

#[cfg(test)]
#[path = "cut_rule_tests.rs"]
mod tests;
