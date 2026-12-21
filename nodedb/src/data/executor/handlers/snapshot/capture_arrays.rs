// SPDX-License-Identifier: BUSL-1.1

//! Tenant snapshot capture of the array engine.
//!
//! Every cell version of each of the tenant's arrays in the snapshot's
//! database is exported, grouped by the vShard its tile's key routes to.
//! A backup keeps each group on the source node of that vShard, so every
//! version is captured once.

use std::collections::BTreeMap;
use std::sync::Arc;

use nodedb_array::schema::ArraySchema;
use nodedb_array::tile::cell_tile_prefix;
use nodedb_types::array_route::array_vshard_for_tile;

use crate::data::executor::core_loop::CoreLoop;
use crate::engine::array::export::ArrayCellVersion;
use crate::types::{ArrayCellsBlob, DatabaseId, TenantId};

fn capture_error(array: &str, detail: impl std::fmt::Display) -> crate::Error {
    crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("snapshot: array '{array}' failed to export: {detail}"),
    }
}

impl CoreLoop {
    /// Every cell version of `tenant`'s arrays in `database_id` on this core,
    /// one blob per `(array, vShard)`.
    pub(super) fn capture_arrays(
        &mut self,
        database_id: DatabaseId,
        tenant: TenantId,
    ) -> crate::Result<Vec<ArrayCellsBlob>> {
        let entries = {
            let mirror = self
                .array_catalog
                .read()
                .map_err(|_| crate::Error::Internal {
                    detail: "snapshot: array catalog lock poisoned".into(),
                })?;
            mirror.all_entries()
        };
        let mut blobs = Vec::new();
        for entry in entries {
            let id = &entry.array_id;
            if id.tenant_id != tenant || id.database_id != database_id {
                continue;
            }
            let schema: ArraySchema = zerompk::from_msgpack(&entry.schema_msgpack)
                .map_err(|e| capture_error(&entry.name, e))?;
            let schema = Arc::new(schema);
            let versions = self
                .array_engine
                .export_cell_versions(id, Arc::clone(&schema), entry.schema_hash)
                .map_err(|e| capture_error(&entry.name, e))?;
            for (vshard, cells) in by_vshard(&entry.name, &schema, entry.prefix_bits, versions)? {
                blobs.push(ArrayCellsBlob {
                    database_id: database_id.as_u64(),
                    tenant_id: tenant.as_u64(),
                    array: entry.name.clone(),
                    vshard,
                    cells: zerompk::to_msgpack_vec(&cells)
                        .map_err(|e| capture_error(&entry.name, e))?,
                });
            }
        }
        Ok(blobs)
    }
}

/// Group `versions` by the vShard a cell write of each routes to. A
/// tombstone or erasure of a coordinate outside the schema's domain has no
/// route: no cell ever lived there, so it is left out.
fn by_vshard(
    array: &str,
    schema: &ArraySchema,
    prefix_bits: u8,
    versions: Vec<ArrayCellVersion>,
) -> crate::Result<BTreeMap<u32, Vec<ArrayCellVersion>>> {
    let mut grouped: BTreeMap<u32, Vec<ArrayCellVersion>> = BTreeMap::new();
    for version in versions {
        let tile_key = match cell_tile_prefix(schema, &version.coord) {
            Ok(tile_key) => tile_key,
            Err(_) if version.payload.is_none() => continue,
            Err(e) => {
                return Err(capture_error(
                    array,
                    format!("tile key of a live cell: {e}"),
                ));
            }
        };
        let vshard = array_vshard_for_tile(tile_key, prefix_bits)
            .map_err(|e| capture_error(array, format!("vShard of tile key {tile_key}: {e}")))?;
        grouped.entry(vshard).or_default().push(version);
    }
    Ok(grouped)
}

#[cfg(test)]
#[path = "capture_arrays_tests.rs"]
mod tests;
