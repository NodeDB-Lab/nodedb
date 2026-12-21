// SPDX-License-Identifier: BUSL-1.1

//! Number the events of one WAL record per row.
//!
//! The Data Plane producer numbers a record's events as it emits them, and
//! WAL catch-up numbers the events it rebuilds from the same record the same
//! way. The n-th event of a record that names a given row and write kind gets
//! occurrence `n - 1` on both paths, so the Event Plane can recognise a
//! rebuilt event it already delivered from the ring, and the reverse.
//!
//! The events of one position arrive close together, but not always back to
//! back: a write's group spreads its rows over several WAL records, and
//! catch-up reads other writes' records between them. So the numbering keeps
//! the counters of the most recent positions it saw, and forgets the oldest
//! beyond [`POSITIONS_KEPT`].

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use crate::types::Lsn;

use super::types::{RowId, WriteEvent, WriteOp};

/// How many recent record positions keep their counters. A write's group
/// appends every part while its order fence holds the vShard, so its parts
/// sit within far fewer records of each other than this.
pub const POSITIONS_KEPT: usize = 4096;

/// The occurrence counters of one record position.
type Counters = HashMap<(Arc<str>, RowId, bool), u32>;

/// Occurrence counters of the recent record positions.
#[derive(Debug, Default)]
pub struct RecordNumbering {
    counters: HashMap<Lsn, Counters>,
    /// Positions in the order their first event arrived.
    order: VecDeque<Lsn>,
}

impl RecordNumbering {
    pub fn new() -> Self {
        Self::default()
    }

    /// Stamp `event` with its occurrence within its record position. An
    /// event that reproduces no record is left alone.
    pub fn stamp(&mut self, event: &mut WriteEvent) {
        let Some(position) = &mut event.record else {
            return;
        };
        if !self.counters.contains_key(&position.lsn) {
            self.order.push_back(position.lsn);
            if self.order.len() > POSITIONS_KEPT
                && let Some(oldest) = self.order.pop_front()
            {
                self.counters.remove(&oldest);
            }
        }
        let count = self
            .counters
            .entry(position.lsn)
            .or_default()
            .entry((
                Arc::clone(&event.collection),
                event.row_id.clone(),
                is_delete(event.op),
            ))
            .or_insert(0);
        position.occurrence = *count;
        *count += 1;
    }
}

/// Whether `op` removes rows. An insert and an update of one row share a
/// kind: the ring and catch-up can tell them apart differently.
pub fn is_delete(op: WriteOp) -> bool {
    match op {
        WriteOp::Delete | WriteOp::BulkDelete { .. } => true,
        WriteOp::Insert
        | WriteOp::Update
        | WriteOp::BulkInsert { .. }
        | WriteOp::Heartbeat
        | WriteOp::Publish => false,
    }
}

#[cfg(test)]
#[path = "record_numbering_tests.rs"]
mod tests;
