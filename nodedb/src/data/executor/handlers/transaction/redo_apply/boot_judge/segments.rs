// SPDX-License-Identifier: BUSL-1.1

//! Cut the replayed stream at the records boot judges, in one forward pass.
//!
//! Replay merges every record by the LSN its ops apply at: a write group's
//! parts and continuations apply at their origin's LSN, wherever they sit
//! in the WAL. So the stream is walked in that order, once: each cut hands
//! out the records that apply below the next judged record and were not
//! handed out yet. A refused record leaves the stream with every record that
//! applies at its LSN.
//!
//! The sync marks walk alongside: each cut raises the marks that take effect
//! below it, so the judge finds the marks its live validate found.

use std::collections::BTreeSet;

use nodedb_wal::WalRecord;
use nodedb_wal::record::{RecordType, SyncSeqAdvancePayload};

use crate::wal::SyncHwmReplayMaps;
use crate::wal::WriteGroupRecord;

/// The records of a stream in the order they apply, and how far the walk
/// went.
pub(super) struct ApplyingOrder {
    /// `(applying LSN, index into the stream)`, sorted by the LSN. The sort
    /// is stable, so records that apply at one LSN keep their WAL order.
    order: Vec<(u64, usize)>,
    next: usize,
    /// `(effective LSN, mark)` of every sync mark, sorted by the LSN.
    marks: Vec<(u64, SyncSeqAdvancePayload)>,
    next_mark: usize,
}

impl ApplyingOrder {
    pub(super) fn new(records: &[WalRecord]) -> crate::Result<Self> {
        let mut order = Vec::with_capacity(records.len());
        let mut marks = Vec::new();
        for (index, record) in records.iter().enumerate() {
            let lsn = record.header.lsn;
            match RecordType::from_raw(record.logical_record_type()) {
                Some(RecordType::WriteGroup) => {
                    let origin = WriteGroupRecord::from_bytes(&record.payload)?
                        .group
                        .origin_at(lsn);
                    order.push((origin, index));
                }
                Some(RecordType::SyncSeqAdvance) => {
                    let mark = SyncSeqAdvancePayload::from_bytes(&record.payload)
                        .map_err(crate::Error::Wal)?;
                    marks.push((mark.effective_lsn(lsn), mark));
                    order.push((lsn, index));
                }
                _ => order.push((lsn, index)),
            }
        }
        order.sort_by_key(|(lsn, _)| *lsn);
        marks.sort_by_key(|(lsn, _)| *lsn);
        Ok(Self {
            order,
            next: 0,
            marks,
            next_mark: 0,
        })
    }

    /// The records of `records`, the stream this order walks, that apply
    /// below `below` and at no LSN of `refused`, past the last cut. Only
    /// these records are copied, once each.
    pub(super) fn take_below(
        &mut self,
        records: &[WalRecord],
        below: u64,
        refused: &BTreeSet<u64>,
    ) -> Vec<WalRecord> {
        let mut taken = Vec::new();
        while let Some(&(lsn, index)) = self.order.get(self.next) {
            if lsn >= below {
                break;
            }
            self.next += 1;
            if !refused.contains(&lsn) {
                taken.push(records[index].clone());
            }
        }
        taken
    }

    /// The sync marks that take effect below `below` and were not raised
    /// yet.
    pub(super) fn marks_below(&mut self, below: u64) -> SyncHwmReplayMaps {
        let mut maps = SyncHwmReplayMaps::default();
        while let Some((lsn, mark)) = self.marks.get(self.next_mark) {
            if *lsn >= below {
                break;
            }
            crate::wal::replay::sync_hwm::apply_sync_seq_advance(mark, &mut maps);
            self.next_mark += 1;
        }
        maps
    }
}

/// Whether replay of `records` writes to any store: every record is one
/// no engine applies, such as a commit boundary, a redo chunk, a sync mark,
/// a cancel marker, or a group's start that carries no row.
pub(super) fn writes_nothing(records: &[WalRecord]) -> crate::Result<bool> {
    for record in records {
        let inert = match RecordType::from_raw(record.logical_record_type()) {
            Some(
                RecordType::RedoBoundary
                | RecordType::RedoChunk
                | RecordType::SyncSeqAdvance
                | RecordType::WriteAborted
                | RecordType::ChangePosition
                | RecordType::ProposalApplied,
            ) => true,
            Some(RecordType::WriteGroup) => WriteGroupRecord::from_bytes(&record.payload)?
                .ops
                .is_empty(),
            _ => false,
        };
        if !inert {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(test)]
#[path = "segments_tests.rs"]
mod tests;
