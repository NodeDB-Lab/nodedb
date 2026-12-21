// SPDX-License-Identifier: BUSL-1.1

//! Array engine checkpoint flush for `CoreLoop`.
//!
//! ## What is at stake
//!
//! `ArrayStore::memtable` is a plain in-memory `Memtable` (see
//! `engine::array::memtable`). Every `INSERT INTO ARRAY` / `DELETE FROM ARRAY`
//! lands there and advances the core watermark (`dispatch::array::mutate`
//! calls `note_write` with the Control Plane's `wal_lsn`). The periodic
//! checkpoint reports those writes as durable, and the manager then removes
//! the `ArrayPut` / `ArrayDelete` records below that LSN. The checkpoint must
//! therefore flush every memtable first. An explicit `ARRAY_FLUSH` and the
//! `flush_cell_threshold` flush in `dispatch::array::mutate` are not ordered
//! against that removal, so they cannot stand in for it.
//!
//! ## Why this reuses `ArrayEngine::flush` rather than writing a checkpoint blob
//!
//! Unlike KV / columnar / the sync gate, the array engine already has a real
//! durable form and a boot path that reads it:
//!
//! * `ArrayEngine::flush` drains the memtable into a compressed sparse segment,
//!   writes it with tmp+fsync+rename, installs it, and persists the per-array
//!   `manifest.ndam` — the manifest write being the commit point that makes the
//!   segment reachable.
//! * `ArrayStore::open` (reached from `ensure_array_open` on the first read after
//!   a restart, and from `ensure_array_open_for_replay` during WAL replay) loads
//!   that manifest and mmaps every segment it names.
//! * `ArrayStore::scan_tiles` and the bitemporal `scan_tiles_at` read segments
//!   and memtable together, so a restored segment answers a slice exactly as the
//!   memtable did before the flush.
//!
//! A checkpoint blob would therefore persist a second, redundant copy of state
//! the engine already knows how to write and read back — and a worse one: it
//! would bypass the tile compression, the per-tile MBR statistics the query
//! planner prunes on, and the compaction path that later merges those segments.
//! The checkpoint calls the existing flush instead.
//!
//! ## What a flush stamps
//!
//! Every flush publishes the core's replay stamp in the array's manifest: the
//! records this core applied, by prefix and ranges. This runs on the core's
//! own thread between tasks, and an applied write is noted before the next
//! task runs, so every record whose cells the memtable holds is named. A
//! record the stamp does not name was not applied yet, and replay applies it.
//!
//! The flush also reports the checkpoint floor (`checkpoint_floor`) as this
//! engine's durable point, the LSN the checkpoint manager may truncate below.
//! It is the stamp's prefix: a record above it can be absent from the
//! applied ranges, so the WAL keeps it.
//!
//! An array whose memtable is empty flushes nothing and leaves its manifest's
//! stamp where it stands. That is not a gap: an empty memtable means every
//! cell ever applied to this array is already in a segment, and the stamp of
//! the flush that wrote it named the record.
//!
//! ## Why the stamp is the manifest's, not `replay_floors.rs`
//!
//! Arrays flush independently of one another, so each array's manifest
//! carries the stamp of its own last flush. `replay_array_wal` skips a record
//! exactly when that stamp names it (`array_replay_skips`).
//!
//! Re-applying a named record is not merely redundant. Its cells would land in
//! the memtable while a segment already holds the same tile version, and the
//! next flush would write that version into a second segment. After a
//! bitemporal audit purge it is worse: the purge physically removes a
//! superseded tile-version from the flushed segment, and a still-retained
//! `ArrayPut` would re-materialise exactly the version the purge erased.

use nodedb_array::types::ArrayId;
use tracing::{info, warn};

use crate::data::executor::core_loop::CoreLoop;
use crate::types::Lsn;

impl CoreLoop {
    /// Flush every array open on this core to disk and return the LSN the array
    /// engine is now durable through.
    ///
    /// Returns `Ok(floor)` only once every array's segment AND manifest have
    /// landed. Any failure returns `Err` — the caller must then clamp the
    /// reported checkpoint LSN to the last LSN the arrays were known durable
    /// through, so a failed flush costs WAL growth instead of the cells it could
    /// not write.
    ///
    /// One array's failure does not abandon the others: every array is flushed
    /// and the first error is reported at the end. The reported LSN is clamped
    /// either way, so stopping early would buy nothing and cost the healthy
    /// arrays their durability — and, with a persistently broken array, cost it
    /// on every cycle from then on.
    ///
    /// Arrays not open on this core are not skipped state: a core only ever
    /// applied cells to arrays it opened, so an unopened array has no memtable
    /// here to lose. Its segments are on disk and its store is opened lazily by
    /// the first read (`ensure_array_open`) or by replay.
    pub(in crate::data::executor) fn checkpoint_array_engines(&mut self) -> crate::Result<Lsn> {
        let durable_through = self.checkpoint_floor();
        let stamp = self.floors.applied_prefix.stamp()?;

        // Collected first: `flush` takes `&mut self.array_engine`, so the id
        // iterator cannot stay borrowed across the loop.
        let ids: Vec<ArrayId> = self.array_engine.array_ids().cloned().collect();
        if ids.is_empty() {
            return Ok(durable_through);
        }

        let mut flushed = 0usize;
        let mut first_error: Option<crate::Error> = None;
        for id in &ids {
            // `Ok(None)` = empty memtable, nothing to write; see the module docs
            // for why the floor is still durable for that array.
            match self.array_engine.flush(id, stamp.clone()) {
                Ok(Some(_)) => flushed += 1,
                Ok(None) => {}
                Err(e) => {
                    let error = crate::Error::Storage {
                        engine: "array".to_string(),
                        detail: format!(
                            "array checkpoint: flush failed for tenant {} array {}: {e}",
                            id.tenant_id.as_u64(),
                            id.name
                        ),
                    };
                    // Every failure is logged where it happened; only the first
                    // is returned, since one clamp is all the caller can apply.
                    warn!(
                        core = self.core_id,
                        array = %id.name,
                        error = %error,
                        "array checkpoint flush failed for one array; continuing with \
                         the rest and clamping this core's checkpoint LSN"
                    );
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                }
            }
        }
        if let Some(e) = first_error {
            return Err(e);
        }

        info!(
            core = self.core_id,
            arrays = ids.len(),
            flushed,
            durable_through_lsn = durable_through.as_u64(),
            replay_prefix = stamp.prefix,
            applied_ranges = stamp.applied_above.len(),
            "array checkpoint flushed"
        );
        Ok(durable_through)
    }

    /// Flush `array_id` once its memtable reached the engine's cell
    /// threshold. [`Self::flush_array`] states what the flush stamps.
    pub(in crate::data::executor) fn flush_array_if_full(
        &mut self,
        array_id: &ArrayId,
    ) -> crate::Result<()> {
        let full = self
            .array_engine
            .needs_flush(array_id)
            .map_err(|e| array_flush_error(array_id, e))?;
        if full {
            self.flush_array(array_id)?;
        }
        Ok(())
    }

    /// Flush `array_id`, stamped with what this core applied.
    ///
    /// The caller noted every record it applied to the array before calling,
    /// so the stamp names each record whose cells the flush writes.
    pub(in crate::data::executor) fn flush_array(
        &mut self,
        array_id: &ArrayId,
    ) -> crate::Result<()> {
        let stamp = self.floors.applied_prefix.stamp()?;
        self.array_engine
            .flush(array_id, stamp)
            .map_err(|e| array_flush_error(array_id, e))?;
        Ok(())
    }
}

fn array_flush_error(
    array_id: &ArrayId,
    e: crate::engine::array::engine::ArrayEngineError,
) -> crate::Error {
    crate::Error::Storage {
        engine: "array".to_string(),
        detail: format!("flush of array '{}': {e}", array_id.name),
    }
}

#[cfg(test)]
#[path = "array_checkpoint_tests.rs"]
mod tests;
