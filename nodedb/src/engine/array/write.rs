// SPDX-License-Identifier: BUSL-1.1

//! Write-path methods for `ArrayEngine`: put/delete cells with shared
//! memtable-stamping core. Recovery routes through `stamp_*` directly so
//! ordering matches the live dispatch path.

use nodedb_array::types::ArrayId;

use super::engine::{ArrayEngine, ArrayEngineResult};
use super::store::ArrayStore;
use super::wal::ArrayPutCell;

impl ArrayEngine {
    /// Stamps the memtable with a caller-supplied LSN. The Control Plane
    /// allocates the LSN at WAL-append time and the Data Plane just
    /// stamps; this is the only write path for the engine.
    ///
    /// Never flushes. A flush must stamp the records its segment holds, and
    /// only the caller knows them: it checks [`Self::needs_flush`] and
    /// flushes with its core's replay stamp.
    ///
    /// `placement` is the vShard whose write stores the cells. Every tile
    /// version the cells write carries it.
    pub fn put_cells(
        &mut self,
        id: &ArrayId,
        placement: u32,
        cells: Vec<ArrayPutCell>,
        wal_lsn: u64,
    ) -> ArrayEngineResult<()> {
        if cells.is_empty() {
            return Ok(());
        }
        stamp_put_cells(self.store_mut(id)?, placement, cells, wal_lsn)
    }

    /// Stamps memtable tombstones (or GDPR erasure markers) with a
    /// caller-supplied LSN. Each cell in `cells` independently selects
    /// the sentinel byte via its `erasure` flag. Every tile version the
    /// cells write carries `placement`, as [`Self::put_cells`] does.
    pub fn delete_cells(
        &mut self,
        id: &ArrayId,
        placement: u32,
        cells: Vec<super::wal::ArrayDeleteCell>,
        wal_lsn: u64,
    ) -> ArrayEngineResult<()> {
        if cells.is_empty() {
            return Ok(());
        }
        stamp_delete_cells(self.store_mut(id)?, placement, cells, wal_lsn)
    }

    /// GDPR-erase a single cell at `(array, coord, system_from_ms)`.
    ///
    /// Writes the `CELL_GDPR_ERASURE_SENTINEL` (`0xFE`) into the memtable as
    /// a new tile version at `system_from_ms`. Any read at
    /// `system_as_of >= system_from_ms` returns `CeilingResult::Erased` for
    /// this coord. The sentinel is physically removed by compaction once the
    /// tile version falls outside the array's `audit_retain_ms` horizon.
    ///
    /// This is equivalent to calling `delete_cells` with `erasure: true`
    /// on a single cell, exposed as a named method for clarity at call sites.
    pub fn gdpr_erase_cell(
        &mut self,
        id: &ArrayId,
        placement: u32,
        coord: Vec<nodedb_array::types::coord::value::CoordValue>,
        system_from_ms: i64,
        wal_lsn: u64,
    ) -> ArrayEngineResult<()> {
        use super::wal::ArrayDeleteCell;
        self.delete_cells(
            id,
            placement,
            vec![ArrayDeleteCell {
                coord,
                system_from_ms,
                erasure: true,
            }],
            wal_lsn,
        )
    }

    /// Whether the array's memtable holds at least `flush_cell_threshold`
    /// live cells.
    pub fn needs_flush(&self, id: &ArrayId) -> ArrayEngineResult<bool> {
        Ok(self.store(id)?.memtable.stats().cell_count >= self.cfg.flush_cell_threshold)
    }

    /// Whether `incoming` more cells can bring the array's memtable, which
    /// holds at least one entry, to `flush_cell_threshold` live cells. A
    /// memtable with no entry never does: a flush cannot make room there.
    pub fn may_fill(&self, id: &ArrayId, incoming: usize) -> ArrayEngineResult<bool> {
        let memtable = &self.store(id)?.memtable;
        if memtable.is_empty() {
            return Ok(false);
        }
        Ok(memtable.stats().cell_count.saturating_add(incoming) >= self.cfg.flush_cell_threshold)
    }
}

/// Check that `tile` does not already hold another vShard's version.
fn check_tile_placement(
    store: &ArrayStore,
    tile: nodedb_array::types::TileId,
    placement: u32,
) -> ArrayEngineResult<()> {
    if let Some(buffer) = store.memtable.tile(&tile)
        && buffer.placement() != placement
    {
        return Err(nodedb_array::ArrayError::InvalidOp {
            detail: format!(
                "tile version ({}, {}) holds vShard {}'s cells; a write of vShard {} \
                 cannot join it",
                tile.hilbert_prefix,
                tile.system_from_ms,
                buffer.placement(),
                placement
            ),
        }
        .into());
    }
    Ok(())
}

/// Shared memtable-stamping core for puts. Recovery routes through here
/// directly so write ordering is identical to the live dispatch path.
pub(crate) fn stamp_put_cells(
    store: &mut ArrayStore,
    placement: u32,
    cells: Vec<ArrayPutCell>,
    lsn: u64,
) -> ArrayEngineResult<()> {
    // A live cell always holds a bound surrogate. One cell under
    // `Surrogate::ZERO` refuses the whole batch before any cell is buffered.
    if let Some(unbound) = cells
        .iter()
        .find(|c| c.surrogate == nodedb_types::Surrogate::ZERO)
    {
        return Err(nodedb_array::ArrayError::InvalidOp {
            detail: format!(
                "array put into '{}' at {:?} carries Surrogate::ZERO; every cell carries the \
                 surrogate its coordinator bound",
                store.schema().name,
                unbound.coord
            ),
        }
        .into());
    }
    let schema = store.schema().clone();
    // Every attr value has its attr's declared type, so a stored column
    // holds one type plus NULL. One refused cell refuses the whole batch.
    schema.check_cells(cells.iter().map(|c| c.attrs.as_slice()))?;
    // Validate coordinates and tile placement for every cell before mutating
    // the memtable or newest version stamps.
    let mut check_tiles = nodedb_array::tile::TilePrefixMemo::new();
    for c in &cells {
        let tile = check_tiles.tile_id(&schema, &c.coord, c.system_from_ms)?;
        check_tile_placement(store, tile, placement)?;
    }
    let mut tiles = nodedb_array::tile::TilePrefixMemo::new();
    for c in cells {
        store.note_version_stamp(placement, c.system_from_ms);
        store.memtable.put_cell_keyed(
            &schema,
            &mut tiles,
            super::memtable::PutCell {
                coord: c.coord,
                attrs: c.attrs,
                surrogate: c.surrogate,
                system_from_ms: c.system_from_ms,
                valid_from_ms: c.valid_from_ms,
                valid_until_ms: c.valid_until_ms,
                placement,
                lsn,
            },
        )?;
    }
    Ok(())
}

pub(crate) fn stamp_delete_cells(
    store: &mut ArrayStore,
    placement: u32,
    cells: Vec<super::wal::ArrayDeleteCell>,
    lsn: u64,
) -> ArrayEngineResult<()> {
    let schema = store.schema().clone();
    // Validate coordinates and tile placement for every cell before mutating
    // the memtable or newest version stamps.
    for c in &cells {
        let tile = nodedb_array::tile::tile_id_for_cell(&schema, &c.coord, c.system_from_ms)?;
        check_tile_placement(store, tile, placement)?;
    }
    for c in cells {
        store.note_version_stamp(placement, c.system_from_ms);
        if c.erasure {
            store
                .memtable
                .erase_cell(&schema, c.coord, c.system_from_ms, placement, lsn)?;
        } else {
            store
                .memtable
                .delete_cell(&schema, c.coord, c.system_from_ms, placement, lsn)?;
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "write_tests.rs"]
mod tests;
