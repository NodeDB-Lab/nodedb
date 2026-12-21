// SPDX-License-Identifier: BUSL-1.1

//! Export every cell version of an array for a backup.
//!
//! A version keeps its system time, and tombstones and erasures are kept, so
//! a restore that re-issues the versions in system-time order rebuilds the
//! array's history. A version held twice, in the memtable and a segment or in
//! two segments, exports once: the memtable copy wins.

use std::collections::HashSet;
use std::sync::Arc;

use nodedb_array::schema::ArraySchema;
use nodedb_array::segment::TilePayload;
use nodedb_array::tile::cell_payload::{CellPayload, is_cell_gdpr_erasure, is_cell_tombstone};
use nodedb_array::tile::sparse_tile::{RowKind, SparseTile};
use nodedb_array::types::ArrayId;
use nodedb_array::types::coord::value::CoordValue;
use serde::{Deserialize, Serialize};

use super::engine::{ArrayEngine, ArrayEngineError, ArrayEngineResult};
use super::memtable::Memtable;
use super::store::ArrayStore;
use super::store_dir::array_dir;

/// One version of one cell.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Serialize,
    Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct ArrayCellVersion {
    pub coord: Vec<CoordValue>,
    /// The system time the version was written at.
    pub system_from_ms: i64,
    /// The cell's contents. `None` for a tombstone or an erasure.
    pub payload: Option<CellPayload>,
    /// A GDPR erasure. Meaningful only when `payload` is `None`.
    pub erased: bool,
    /// The vShard whose write stored the version. A snapshot install keeps
    /// it. A backup restore writes under the vShard it restores into.
    pub placement: u32,
}

impl ArrayEngine {
    /// Every cell version of `id` on this core. An array this core holds no
    /// directory for has none, and it is not opened.
    pub fn export_cell_versions(
        &mut self,
        id: &ArrayId,
        schema: Arc<ArraySchema>,
        schema_hash: u64,
    ) -> ArrayEngineResult<Vec<ArrayCellVersion>> {
        if !self.arrays.contains_key(id) {
            if !array_dir(&self.cfg.root, id).exists() {
                return Ok(Vec::new());
            }
            self.open_array(id.clone(), schema, schema_hash)?;
        }
        let store = self.store(id)?;
        export_store(store)
    }
}

pub(super) fn export_store(store: &ArrayStore) -> ArrayEngineResult<Vec<ArrayCellVersion>> {
    let mut out = Vec::new();
    let mut seen: HashSet<(Vec<u8>, i64)> = HashSet::new();
    for (tile_id, buffer) in store.memtable.iter() {
        for (coord_key, bytes) in buffer.iter_raw() {
            if seen.insert((coord_key.to_vec(), tile_id.system_from_ms)) {
                out.push(version(
                    Memtable::decode_coord_key(coord_key)?,
                    tile_id.system_from_ms,
                    buffer.placement(),
                    bytes,
                )?);
            }
        }
    }
    for (segment_id, handle) in &store.segments {
        let reader = handle.reader();
        for (idx, entry) in reader.tiles().iter().enumerate() {
            match reader.read_tile(idx)? {
                TilePayload::Sparse(tile) => {
                    let mut rows = Vec::new();
                    sparse_versions(
                        &tile,
                        entry.tile_id.system_from_ms,
                        entry.placement,
                        &mut rows,
                    )?;
                    for row in rows {
                        let key = zerompk::to_msgpack_vec(&row.coord).map_err(|e| {
                            ArrayEngineError::Io {
                                detail: format!("array export: encode a coordinate: {e}"),
                            }
                        })?;
                        if seen.insert((key, row.system_from_ms)) {
                            out.push(row);
                        }
                    }
                }
                TilePayload::Dense(_) => {
                    return Err(ArrayEngineError::Io {
                        detail: format!(
                            "array export: unexpected dense tile {:?} in segment {segment_id}",
                            entry.tile_id
                        ),
                    });
                }
            }
        }
    }
    Ok(out)
}

fn version(
    coord: Vec<CoordValue>,
    system_from_ms: i64,
    placement: u32,
    bytes: &[u8],
) -> ArrayEngineResult<ArrayCellVersion> {
    let (payload, erased) = if is_cell_tombstone(bytes) {
        (None, false)
    } else if is_cell_gdpr_erasure(bytes) {
        (None, true)
    } else {
        (Some(CellPayload::decode(bytes)?), false)
    };
    Ok(ArrayCellVersion {
        coord,
        system_from_ms,
        payload,
        erased,
        placement,
    })
}

/// The rows of one flushed tile version. Attribute columns hold live rows
/// only, so they are indexed by the live-row index.
fn sparse_versions(
    tile: &SparseTile,
    system_from_ms: i64,
    placement: u32,
    out: &mut Vec<ArrayCellVersion>,
) -> ArrayEngineResult<()> {
    let mut live_row = 0usize;
    for row in 0..tile.row_count() {
        let coord = tile
            .dim_dicts
            .iter()
            .map(|dict| {
                dict.indices
                    .get(row)
                    .and_then(|&i| dict.values.get(i as usize))
                    .cloned()
                    .ok_or_else(|| corrupt(row))
            })
            .collect::<ArrayEngineResult<Vec<_>>>()?;
        let kind = tile.row_kind(row)?;
        let payload = match kind {
            RowKind::Live => {
                let attrs = tile
                    .attr_cols
                    .iter()
                    .map(|col| col.get(live_row).cloned().ok_or_else(|| corrupt(row)))
                    .collect::<ArrayEngineResult<Vec<_>>>()?;
                live_row += 1;
                Some(CellPayload {
                    valid_from_ms: *tile.valid_from_ms.get(row).ok_or_else(|| corrupt(row))?,
                    valid_until_ms: *tile.valid_until_ms.get(row).ok_or_else(|| corrupt(row))?,
                    attrs,
                    surrogate: tile.live_surrogate(row)?,
                })
            }
            RowKind::Tombstone | RowKind::GdprErased => None,
        };
        out.push(ArrayCellVersion {
            coord,
            system_from_ms,
            payload,
            erased: kind == RowKind::GdprErased,
            placement,
        });
    }
    Ok(())
}

fn corrupt(row: usize) -> ArrayEngineError {
    ArrayEngineError::Io {
        detail: format!("array export: sparse tile row {row} is out of range"),
    }
}

#[cfg(test)]
#[path = "export_tests.rs"]
mod tests;
