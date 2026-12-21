// SPDX-License-Identifier: BUSL-1.1

//! The vShard an array cell's tile routes to, from the array's catalog row.
//!
//! Every array cell write routes by this one rule: SQL DML, Lite sync, and
//! restore. A read leg reads the tiles of one such vShard, so a write placed
//! by it is the write a read finds.

use nodedb_array::schema::ArraySchema;
use nodedb_array::tile::cell_tile_prefix;
use nodedb_array::types::coord::value::CoordValue;
use nodedb_types::array_route::array_vshard_for_tile;

use super::ArrayCatalogEntry;
use crate::types::VShardId;

/// The vShard that owns the tile of the cell at `coord` of `entry`'s array.
/// `Err` when the schema does not decode, the coordinate lies outside the
/// schema's domain, or the routing granularity is out of range.
pub(crate) fn cell_tile_vshard(
    entry: &ArrayCatalogEntry,
    coord: &[CoordValue],
) -> crate::Result<VShardId> {
    let schema: ArraySchema =
        zerompk::from_msgpack(&entry.schema_msgpack).map_err(|e| crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!("array '{}' schema: {e}", entry.name),
        })?;
    let tile_key = cell_tile_prefix(&schema, coord).map_err(|e| crate::Error::BadRequest {
        detail: format!("array '{}' cell {coord:?}: {e}", entry.name),
    })?;
    let vshard =
        array_vshard_for_tile(tile_key, entry.prefix_bits).map_err(|e| crate::Error::Internal {
            detail: format!("array '{}' routing: {e}", entry.name),
        })?;
    Ok(VShardId::new(vshard))
}

#[cfg(test)]
#[path = "tile_vshard_tests.rs"]
mod tests;
