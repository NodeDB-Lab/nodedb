// SPDX-License-Identifier: BUSL-1.1

//! The undo log of a batched install, in two lanes that share one order.
//!
//! - The spill lane holds every entry with plain data ([`SpilledUndo`]),
//!   in a [`RevSpool`] that spills into one file of the install's space
//!   past its threshold, and reads back newest first.
//! - The RAM lane holds the snapshots of in-memory engine state that have
//!   no spilled form. Each records the spill-lane position it follows, so
//!   the two lanes merge back into write order.
//!
//! A snapshot that the undo of an earlier entry overwrites whole is not
//! kept ([`SnapshotKeys`]): only the first touch of a key reverses the
//! install.
//!
//! The whole-record install keeps its undo log in a `Vec`, and never builds
//! this.

use std::collections::{HashMap, HashSet};

use nodedb_array::types::{ArrayId, TileId};

use crate::data::executor::handlers::spill::tiered::{RevSpool, SpillSpace, SpillWeight};
use crate::data::executor::handlers::transaction::undo::fts_doc::FtsDocUndo;
use crate::data::executor::handlers::transaction::undo::spilled::SpilledUndo;
use crate::data::executor::handlers::transaction::undo::{UndoEntry, UndoError};
use crate::types::{DatabaseId, TenantId};
use crate::wal::redo::replay_arm::RedoArm;

use super::super::super::state::CollectionKey;
use super::undo_drain::UndoDrain;

/// The arm and the batch whose write an undo entry reverses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, zerompk::ToMessagePack, zerompk::FromMessagePack)]
pub(in crate::data::executor::handlers::transaction::redo_apply) struct BatchAt {
    pub arm: RedoArm,
    /// The batch's index among every batch of the stream.
    pub batch: u32,
}

impl SpillWeight for BatchAt {
    fn spill_weight(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

/// A snapshot entry of the RAM lane.
pub(super) struct RamUndo {
    /// The spill-lane position the entry follows: every spill-lane entry
    /// below it was recorded before it, every one at or above it after.
    pub(super) follows: u64,
    pub(super) at: BatchAt,
    pub(super) entry: UndoEntry,
}

/// The keys whose pre-install state a kept snapshot holds.
///
/// Each undo of such a snapshot overwrites its key's whole state, and no
/// other undo entry reads or writes that state. So among the snapshots of
/// one key, the oldest decides the state a rollback leaves, and the later
/// ones change nothing once it applies. A write that reads or writes the
/// key's state outside a snapshot ends the run: the next snapshot of the
/// key is kept, so that write's undo sees the state it saw.
///
/// - A timeseries collection: memtable, last-value cache and series
///   catalog. A `TRUNCATE` and an ended-partition install end the run. A
///   flush between two batches does not: its undo reads and writes none of
///   that state. The
///   ingest timer each snapshot also holds is core-wide: the install's
///   oldest ingest snapshot is a first touch, so it applies last and puts
///   the timer back.
/// - A CRDT collection's Loro document.
/// - An array memtable tile.
#[derive(Default)]
struct SnapshotKeys {
    timeseries: HashSet<CollectionKey>,
    crdt: HashMap<(DatabaseId, TenantId), HashSet<String>>,
    tiles: HashMap<ArrayId, HashSet<TileId>>,
}

impl SnapshotKeys {
    /// Drop from `entry` what an earlier snapshot already reverses. `false`
    /// when nothing of it is left to keep.
    fn keep(&mut self, entry: &mut UndoEntry) -> bool {
        match entry {
            UndoEntry::TimeseriesIngest(undo) => {
                if self.timeseries.contains(&undo.collection_key) {
                    return false;
                }
                self.timeseries.insert(undo.collection_key.clone());
                true
            }
            UndoEntry::TimeseriesTruncate(undo) => {
                self.timeseries.remove(&undo.collection_key);
                true
            }
            UndoEntry::TimeseriesTruncateFlush(undo) => {
                self.timeseries.remove(&undo.collection_key);
                true
            }
            UndoEntry::TimeseriesEndedInstall(undo) => {
                self.timeseries.remove(&undo.collection_key);
                true
            }
            // The flush drains the memtable, and its undo leaves the
            // memtable alone: the run's first snapshot, which applies after
            // it, puts the memtable back whole. So the run goes on, and the
            // RAM lane holds one memtable copy however often the install
            // flushes.
            UndoEntry::TimeseriesInstallFlush(_) => true,
            UndoEntry::CrdtCollection(undo) => {
                let collections = self
                    .crdt
                    .entry((undo.database_id, undo.tenant_id))
                    .or_default();
                if collections.contains(undo.collection.as_str()) {
                    return false;
                }
                collections.insert(undo.collection.clone());
                true
            }
            UndoEntry::ArrayTiles { array_id, snapshot } => {
                let tiles = self.tiles.entry(array_id.clone()).or_default();
                snapshot.retain_tiles(|tile| tiles.insert(*tile));
                !snapshot.is_empty()
            }
            _ => true,
        }
    }
}

/// Why a drain stopped.
pub(in crate::data::executor::handlers::transaction::redo_apply) enum DrainStop {
    /// An entry did not reverse.
    Undo(UndoError),
    /// The spilled entry at forward position `entry_index` could not be
    /// read back.
    Read {
        entry_index: usize,
        error: crate::Error,
    },
}

/// The undo log of one batched install. See the module doc.
pub(in crate::data::executor::handlers::transaction::redo_apply) struct SpillableUndo {
    /// The batch the arms run.
    at: BatchAt,
    spilled: RevSpool<(BatchAt, SpilledUndo)>,
    /// Ascending by `follows`, in record order among equal ones.
    ram: Vec<RamUndo>,
    ram_bytes: usize,
    keys: SnapshotKeys,
}

impl Default for SpillableUndo {
    fn default() -> Self {
        Self {
            at: BatchAt {
                arm: RedoArm::Reconstitute,
                batch: 0,
            },
            spilled: RevSpool::default(),
            ram: Vec::new(),
            ram_bytes: 0,
            keys: SnapshotKeys::default(),
        }
    }
}

/// The forward position in the log of an entry recorded after
/// `spill_before` spill-lane and `ram_before` RAM-lane entries.
pub(super) fn forward(spill_before: u64, ram_before: usize) -> usize {
    usize::try_from(spill_before).map_or(usize::MAX, |spill| spill.saturating_add(ram_before))
}

/// The RAM a snapshot entry holds: its own size, and the heap its copies
/// and the state the engine gave up for it hold. A detached vector index
/// and the rows a columnar truncate moved out count by their headers: the
/// engine held the same bytes before.
pub(super) fn ram_weight(entry: &UndoEntry) -> usize {
    let held = match entry {
        UndoEntry::TimeseriesIngest(undo) => undo.held_bytes(),
        UndoEntry::TimeseriesTruncate(undo) => undo.held_bytes(),
        UndoEntry::TimeseriesTruncateFlush(undo) => undo.held_bytes(),
        UndoEntry::VectorTruncate(undo) => {
            undo.collection.len()
                + undo.index_key.2.len()
                + undo.sidecars.len()
                    * std::mem::size_of::<
                        crate::data::executor::handlers::transaction::undo::row_version::RowVersionFloor,
                    >()
                + undo.texts.iter().map(FtsDocUndo::held_bytes).sum::<usize>()
        }
        _ => 0,
    };
    std::mem::size_of::<UndoEntry>() + held
}

impl SpillableUndo {
    /// Name the batch whose writes the next entries reverse.
    pub(in crate::data::executor::handlers::transaction::redo_apply) fn enter(
        &mut self,
        at: BatchAt,
    ) {
        self.at = at;
    }

    /// Record the entries that reverse one write, in write order.
    pub(in crate::data::executor::handlers::transaction::redo_apply) fn record(
        &mut self,
        entries: impl IntoIterator<Item = UndoEntry>,
    ) {
        for mut entry in entries {
            if !self.keys.keep(&mut entry) {
                continue;
            }
            match SpilledUndo::try_from(entry) {
                Ok(spilled) => {
                    self.spilled.push((self.at, spilled));
                }
                Err(entry) => {
                    self.ram_bytes += ram_weight(&entry);
                    self.ram.push(RamUndo {
                        follows: self.spilled.len(),
                        at: self.at,
                        entry,
                    });
                }
            }
        }
    }

    /// Whether the log keeps a snapshot of the timeseries collection `key`
    /// that a rollback applies after every later entry of the collection.
    pub(in crate::data::executor::handlers::transaction::redo_apply) fn holds_ts_snapshot(
        &self,
        key: &CollectionKey,
    ) -> bool {
        self.keys.timeseries.contains(key)
    }

    /// The entries the log holds, in both lanes.
    pub(in crate::data::executor::handlers::transaction::redo_apply) fn len(&self) -> u64 {
        self.spilled.len().saturating_add(self.ram.len() as u64)
    }

    /// Whether the log holds no entry.
    pub(in crate::data::executor::handlers::transaction::redo_apply) fn is_empty(&self) -> bool {
        self.spilled.len() == 0 && self.ram.is_empty()
    }

    /// RAM the spill lane holds and can spill.
    pub(in crate::data::executor::handlers::transaction::redo_apply) fn hot_bytes(&self) -> usize {
        self.spilled.tail_bytes()
    }

    /// RAM the RAM lane holds: it cannot spill.
    pub(in crate::data::executor::handlers::transaction::redo_apply) fn pinned_bytes(
        &self,
    ) -> usize {
        self.ram_bytes
    }

    /// Append the spill lane's RAM entries to its file in `space`.
    pub(in crate::data::executor::handlers::transaction::redo_apply) fn spill(
        &mut self,
        space: &mut SpillSpace,
    ) -> crate::Result<()> {
        self.spilled.spill(space, "undo")
    }

    /// The entries of the RAM lane, for the settle of an install that
    /// succeeded.
    pub(in crate::data::executor::handlers::transaction::redo_apply) fn ram_entries_mut(
        &mut self,
    ) -> impl Iterator<Item = &mut UndoEntry> {
        self.ram.iter_mut().map(|ram| &mut ram.entry)
    }

    /// The log as a drain that hands the entries back newest first, one
    /// batch at a time (see `undo_drain`).
    pub(in crate::data::executor::handlers::transaction::redo_apply) fn into_drain(
        self,
    ) -> UndoDrain {
        UndoDrain::new(self.spilled.into_newest_first(), self.ram)
    }

    /// Entries the spill lane took.
    #[cfg(test)]
    pub(in crate::data::executor::handlers::transaction::redo_apply) fn spill_lane_len(
        &self,
    ) -> u64 {
        self.spilled.len()
    }

    /// Entries the RAM lane holds.
    #[cfg(test)]
    pub(in crate::data::executor::handlers::transaction::redo_apply) fn ram_lane_len(
        &self,
    ) -> usize {
        self.ram.len()
    }
}

#[cfg(test)]
#[path = "undo_tests.rs"]
pub(in crate::data::executor::handlers::transaction::redo_apply::batched) mod tests;
