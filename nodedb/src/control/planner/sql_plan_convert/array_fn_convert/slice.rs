// SPDX-License-Identifier: BUSL-1.1

//! ARRAY_SLICE → `PhysicalPlan::ClusterArray(ClusterArrayOp::Slice)`.

use nodedb_array::types::ArrayId;
use nodedb_sql::ArraySliceVisitArgs;

use crate::bridge::envelope::PhysicalPlan;
use crate::types::TenantId;
use nodedb_physical::physical_plan::ClusterArrayOp;

use super::super::convert::ConvertContext;
use super::helpers::{decode_schema, load_entry, resolve_attr_indices, resolve_slice};
use super::region::lower_zone;
use super::tile_keys::compute_slice_tile_keys;
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

pub(crate) fn convert_slice(
    args: ArraySliceVisitArgs<'_>,
    tenant_id: TenantId,
    ctx: &ConvertContext,
) -> crate::Result<Vec<PhysicalTask>> {
    let ArraySliceVisitArgs {
        name,
        slice: slice_ast,
        attr_projection,
        limit,
        zone,
        temporal,
        physical,
    } = args;
    let entry = load_entry(name, tenant_id, ctx)?;
    let schema = decode_schema(&entry)?;

    let mut slice = resolve_slice("ARRAY_SLICE", name, slice_ast, &schema)?;
    // A zone narrows the box before it is encoded, so pruning and the
    // cluster fan-out both see the zone's extent.
    let zone_msgpack = match zone {
        None => Vec::new(),
        Some(zone) => {
            let lowered = lower_zone(
                "ARRAY_SLICE",
                name,
                zone,
                &schema,
                &mut slice,
                &ctx.crs_context(),
            )?;
            zerompk::to_msgpack_vec(&lowered).map_err(|e| crate::Error::Serialization {
                format: "msgpack".into(),
                detail: format!("array slice zone encode: {e}"),
            })?
        }
    };
    let slice_msgpack =
        zerompk::to_msgpack_vec(&slice).map_err(|e| crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!("array slice encode: {e}"),
        })?;

    let (system_time, valid_at_ms) = super::helpers::resolve_array_temporal_scope(*temporal)?;
    let attr_indices = resolve_attr_indices(name, attr_projection, &schema)?;
    let aid = ArrayId::in_database(tenant_id, ctx.database_id, name);
    let vshard = ctx.collection_key(name).vshard();

    // The routing loop intercepts the ClusterArray variant and calls
    // ArrayCoordinator::coord_slice instead of sending to the local SPSC
    // bridge. The coordinator fans out only to the shards that own a tile
    // the slice covers. An empty list fans out to every shard.
    let slice_tile_keys = compute_slice_tile_keys(&schema, &slice.dim_ranges, entry.prefix_bits);
    let plan = PhysicalPlan::ClusterArray(ClusterArrayOp::Slice {
        array_id: aid,
        slice_msgpack,
        attr_projection: attr_indices,
        limit,
        slice_tile_keys,
        prefix_bits: entry.prefix_bits,
        system_time,
        valid_at_ms,
        zone_msgpack,
        physical,
    });

    Ok(vec![PhysicalTask {
        tenant_id,
        vshard_id: vshard,
        database_id: ctx.database_id,
        plan,
        post_set_op: PostSetOp::None,
        txn_id: None,
    }])
}

#[cfg(test)]
#[path = "slice_tests.rs"]
mod tests;
