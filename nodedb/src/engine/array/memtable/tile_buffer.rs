// SPDX-License-Identifier: BUSL-1.1

//! In-memory write buffer for a single array.
//!
//! Cells are bucketed into [`TileBuffer`]s keyed by [`TileId`]
//! (`hilbert_prefix`, `system_from_ms`), so a flush drops each bucket
//! through a [`SparseTileBuilder`] without re-bucketing. Each
//! `TileBuffer` stores raw byte values — either an encoded
//! [`nodedb_array::tile::cell_payload::CellPayload`] or the
//! [`nodedb_array::tile::cell_payload::CELL_TOMBSTONE_SENTINEL`] marker.
//!
//! Deletes are appended as tombstone versions: calling `delete_cell`
//! with `system_from_ms = T` inserts a new tile-version entry at
//! `TileId(prefix, T)` with the tombstone sentinel bytes. The earlier
//! live version at `TileId(prefix, T-1)` is unmodified, which is the
//! correct bitemporal behaviour — the old system-time fact is preserved;
//! the new system-time fact records the deletion.
//!
//! Every tile version carries its placement: the vShard whose write stored
//! it. All writes of one tile version come from one write, so they share
//! one placement.

use std::collections::{BTreeMap, HashMap};

use nodedb_array::ArrayResult;
use nodedb_array::schema::ArraySchema;
use nodedb_array::tile::cell_payload::{
    CELL_GDPR_ERASURE_SENTINEL, CELL_TOMBSTONE_SENTINEL, CellPayload, is_cell_gdpr_erasure,
    is_cell_sentinel, is_cell_tombstone,
};
use nodedb_array::tile::sparse_tile::{RowKind, SparseRow, SparseTile, SparseTileBuilder};
use nodedb_array::tile::{TilePrefixMemo, tile_id_for_cell};
use nodedb_array::types::TileId;
use nodedb_array::types::cell_value::value::CellValue;
use nodedb_array::types::coord::value::CoordValue;
use nodedb_types::Surrogate;

/// Raw-byte write buffer for a single tile version.
///
/// Keys are zerompk-encoded coordinates (`Vec<u8>`). Values are either an
/// encoded `CellPayload` or `CELL_TOMBSTONE_SENTINEL`. Using the encoded form
/// as the key avoids the need for `Ord` or `Hash` on `CoordValue`.
#[derive(Debug, Clone, zerompk::ToMessagePack, zerompk::FromMessagePack)]
pub struct TileBuffer {
    /// coord_key → payload bytes. coord_key = zerompk of `Vec<CoordValue>`.
    entries: HashMap<Vec<u8>, Vec<u8>>,
    /// Highest WAL LSN that produced a row or tombstone in this buffer.
    last_lsn: u64,
    /// The vShard whose write stored this tile version.
    placement: u32,
}

impl TileBuffer {
    /// An empty tile version stored under `placement`.
    pub fn new(placement: u32) -> Self {
        Self {
            entries: HashMap::new(),
            last_lsn: 0,
            placement,
        }
    }

    /// The vShard whose write stored this tile version.
    pub fn placement(&self) -> u32 {
        self.placement
    }

    /// Iterate over all raw coord keys stored in this tile version.
    pub fn all_coord_keys(&self) -> impl Iterator<Item = &[u8]> {
        self.entries.keys().map(|k| k.as_slice())
    }

    /// Iterate over every `(coord_key, payload_or_sentinel)` entry.
    pub fn iter_raw(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        self.entries
            .iter()
            .map(|(key, bytes)| (key.as_slice(), bytes.as_slice()))
    }

    fn encode_coord(coord: &Vec<CoordValue>) -> ArrayResult<Vec<u8>> {
        zerompk::to_msgpack_vec(coord).map_err(|e| {
            nodedb_array::error::ArrayError::SegmentCorruption {
                detail: format!("encode coord key: {e}"),
            }
        })
    }

    fn decode_coord(key: &[u8]) -> ArrayResult<Vec<CoordValue>> {
        zerompk::from_msgpack(key).map_err(|e| nodedb_array::error::ArrayError::SegmentCorruption {
            detail: format!("decode coord key: {e}"),
        })
    }

    /// Return the raw stored bytes (encoded `CellPayload` or sentinel) for the
    /// given `coord`, or `None` if the coord is not present in this tile version.
    pub fn get_cell_bytes(&self, coord: &[CoordValue]) -> Option<&[u8]> {
        let key = Self::encode_coord(&coord.to_vec()).ok()?;
        self.entries.get(&key).map(|v| v.as_slice())
    }

    /// Insert or overwrite a cell version. `payload_bytes` must be the
    /// zerompk encoding of a [`CellPayload`].
    pub fn push_raw(
        &mut self,
        coord: &Vec<CoordValue>,
        payload_bytes: Vec<u8>,
        lsn: u64,
    ) -> ArrayResult<()> {
        let key = Self::encode_coord(coord)?;
        self.entries.insert(key, payload_bytes);
        self.last_lsn = self.last_lsn.max(lsn);
        Ok(())
    }

    /// Insert a tombstone sentinel for `coord` in this version.
    pub fn push_tombstone(&mut self, coord: &Vec<CoordValue>, lsn: u64) -> ArrayResult<()> {
        let key = Self::encode_coord(coord)?;
        self.entries.insert(key, CELL_TOMBSTONE_SENTINEL.to_vec());
        self.last_lsn = self.last_lsn.max(lsn);
        Ok(())
    }

    /// Insert a GDPR erasure sentinel for `coord` in this version.
    ///
    /// Distinct from tombstone: byte value `0xFE` vs `0xFF`. The ceiling
    /// resolver and compaction path treat them differently — erasure markers
    /// are physically removed by compaction once outside the audit-retention
    /// horizon, whereas tombstones may be retained.
    pub fn push_erasure(&mut self, coord: &Vec<CoordValue>, lsn: u64) -> ArrayResult<()> {
        let key = Self::encode_coord(coord)?;
        self.entries
            .insert(key, CELL_GDPR_ERASURE_SENTINEL.to_vec());
        self.last_lsn = self.last_lsn.max(lsn);
        Ok(())
    }

    /// Count of entries (including tombstones).
    pub fn entry_count(&self) -> usize {
        self.entries.len()
    }

    /// Count of live (non-sentinel) entries — both tombstones and GDPR erasures
    /// are excluded.
    pub fn live_cell_count(&self) -> usize {
        self.entries
            .values()
            .filter(|v| !is_cell_sentinel(v))
            .count()
    }

    pub fn last_lsn(&self) -> u64 {
        self.last_lsn
    }

    /// Replay buffered entries into a fresh `SparseTile`.
    ///
    /// Live entries produce [`RowKind::Live`] rows with full payload.
    /// Sentinel entries (tombstone / GDPR erasure) are persisted as
    /// [`RowKind::Tombstone`] / [`RowKind::GdprErased`] rows so they
    /// survive the flush → segment round-trip. Compaction's retention
    /// policy is the only path permitted to drop them.
    pub fn materialise(&self, schema: &ArraySchema) -> ArrayResult<SparseTile> {
        let mut b = SparseTileBuilder::new(schema);
        for (coord_key, bytes) in &self.entries {
            let coord = Self::decode_coord(coord_key)?;
            if is_cell_tombstone(bytes) {
                b.push_row(SparseRow::sentinel(&coord, RowKind::Tombstone))?;
            } else if is_cell_gdpr_erasure(bytes) {
                b.push_row(SparseRow::sentinel(&coord, RowKind::GdprErased))?;
            } else {
                let payload = CellPayload::decode(bytes)?;
                b.push_row(SparseRow::live(
                    &coord,
                    &payload.attrs,
                    payload.surrogate,
                    payload.valid_from_ms,
                    payload.valid_until_ms,
                ))?;
            }
        }
        Ok(b.build())
    }
}

#[derive(Debug, Default)]
pub struct MemtableStats {
    pub tile_count: usize,
    pub cell_count: usize,
    pub max_lsn: u64,
}

#[derive(Debug, Default)]
pub struct Memtable {
    tiles: BTreeMap<TileId, TileBuffer>,
}

/// Arguments for [`Memtable::put_cell`].
pub struct PutCell {
    pub coord: Vec<CoordValue>,
    pub attrs: Vec<CellValue>,
    pub surrogate: Surrogate,
    pub system_from_ms: i64,
    pub valid_from_ms: i64,
    pub valid_until_ms: i64,
    /// The vShard whose write stores the cell.
    pub placement: u32,
    pub lsn: u64,
}

impl Memtable {
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert a cell at `(coord, system_from_ms)`. The `system_from_ms`
    /// participates in the tile key so two writes at different
    /// system-time stamps produce two separate tile entries.
    pub fn put_cell(&mut self, schema: &ArraySchema, args: PutCell) -> ArrayResult<TileId> {
        self.put_cell_keyed(schema, &mut TilePrefixMemo::new(), args)
    }

    /// [`Self::put_cell`] for one cell of a batch. `tiles` carries the last
    /// cell's tile key, so a run of cells in one tile encodes it once.
    pub fn put_cell_keyed(
        &mut self,
        schema: &ArraySchema,
        tiles: &mut TilePrefixMemo,
        args: PutCell,
    ) -> ArrayResult<TileId> {
        let PutCell {
            coord,
            attrs,
            surrogate,
            system_from_ms,
            valid_from_ms,
            valid_until_ms,
            placement,
            lsn,
        } = args;
        let tile = tiles.tile_id(schema, &coord, system_from_ms)?;
        let payload = CellPayload {
            valid_from_ms,
            valid_until_ms,
            attrs,
            surrogate,
        };
        let bytes = payload.encode()?;
        self.buffer(tile, placement)?.push_raw(&coord, bytes, lsn)?;
        Ok(tile)
    }

    /// The buffer of `tile`, created under `placement` when absent. `Err`
    /// when `tile` holds a version another vShard stored: one tile version
    /// is one write's, so its cells share one placement.
    fn buffer(&mut self, tile: TileId, placement: u32) -> ArrayResult<&mut TileBuffer> {
        let buffer = self
            .tiles
            .entry(tile)
            .or_insert_with(|| TileBuffer::new(placement));
        if buffer.placement != placement {
            return Err(nodedb_array::error::ArrayError::InvalidOp {
                detail: format!(
                    "tile version ({}, {}) holds vShard {}'s cells; a write of vShard {} \
                     cannot join it",
                    tile.hilbert_prefix, tile.system_from_ms, buffer.placement, placement
                ),
            });
        }
        Ok(buffer)
    }

    /// Append a tombstone version for `(coord, system_from_ms)`, stored
    /// under `placement`. Creates a new tile-version entry in the memtable;
    /// does NOT mutate any earlier version for this coord.
    pub fn delete_cell(
        &mut self,
        schema: &ArraySchema,
        coord: Vec<CoordValue>,
        system_from_ms: i64,
        placement: u32,
        lsn: u64,
    ) -> ArrayResult<TileId> {
        let tile = tile_id_for_cell(schema, &coord, system_from_ms)?;
        self.buffer(tile, placement)?.push_tombstone(&coord, lsn)?;
        Ok(tile)
    }

    /// Append a GDPR erasure version for `(coord, system_from_ms)`. Writes
    /// the `0xFE` sentinel rather than the `0xFF` tombstone. The ceiling
    /// resolver returns `CeilingResult::Erased` for this coord at any
    /// `system_as_of >= system_from_ms`. The version is stored under
    /// `placement`.
    pub fn erase_cell(
        &mut self,
        schema: &ArraySchema,
        coord: Vec<CoordValue>,
        system_from_ms: i64,
        placement: u32,
        lsn: u64,
    ) -> ArrayResult<TileId> {
        let tile = tile_id_for_cell(schema, &coord, system_from_ms)?;
        self.buffer(tile, placement)?.push_erasure(&coord, lsn)?;
        Ok(tile)
    }

    /// The buffer of `tile`, if the memtable holds one.
    pub fn tile(&self, tile: &TileId) -> Option<&TileBuffer> {
        self.tiles.get(tile)
    }

    /// Put `tile` back to `buffer`, or drop it when `buffer` is `None`.
    pub fn restore_tile(&mut self, tile: TileId, buffer: Option<TileBuffer>) {
        match buffer {
            Some(buffer) => {
                self.tiles.insert(tile, buffer);
            }
            None => {
                self.tiles.remove(&tile);
            }
        }
    }

    pub fn stats(&self) -> MemtableStats {
        let mut s = MemtableStats::default();
        for b in self.tiles.values() {
            s.tile_count += 1;
            s.cell_count += b.live_cell_count();
            s.max_lsn = s.max_lsn.max(b.last_lsn());
        }
        s
    }

    pub fn is_empty(&self) -> bool {
        self.tiles.values().all(|b| b.entry_count() == 0)
    }

    /// Decode a raw coord key (zerompk-encoded `Vec<CoordValue>`) back to a
    /// typed coordinate. Exposed so the store's ceiling scan can reconstruct
    /// the full coordinate list from memtable entries.
    pub fn decode_coord_key(key: &[u8]) -> ArrayResult<Vec<CoordValue>> {
        TileBuffer::decode_coord(key)
    }

    /// Drain tiles in `TileId`-ascending order (BTreeMap guarantees this).
    pub fn drain_sorted(&mut self) -> Vec<(TileId, TileBuffer)> {
        std::mem::take(&mut self.tiles).into_iter().collect()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&TileId, &TileBuffer)> {
        self.tiles.iter()
    }

    /// Returns an iterator over all tile versions for `hilbert_prefix` whose
    /// `system_from_ms <= system_as_of`, ordered **newest-first**.
    ///
    /// Used by the bitemporal ceiling resolver in DP read handlers.
    pub fn iter_tile_versions(
        &self,
        hilbert_prefix: u64,
        system_as_of: i64,
    ) -> impl Iterator<Item = (TileId, &TileBuffer)> {
        use nodedb_array::types::TileId as Tid;
        let lo = Tid::new(hilbert_prefix, i64::MIN);
        let hi = Tid::new(hilbert_prefix, system_as_of);
        self.tiles.range(lo..=hi).rev().map(|(&id, buf)| (id, buf))
    }
}

/// One flushed tile record — returned to the flush path so it can build
/// the manifest entry and WAL flush record.
pub struct MemtableEntry {
    pub tile_id: TileId,
    pub tile: SparseTile,
}

#[cfg(test)]
#[path = "tile_buffer_tests.rs"]
mod tests;
