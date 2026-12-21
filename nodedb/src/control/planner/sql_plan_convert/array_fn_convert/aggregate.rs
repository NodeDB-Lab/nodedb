// SPDX-License-Identifier: BUSL-1.1

//! ARRAY_AGG → `PhysicalPlan::ClusterArray(ClusterArrayOp::Agg)`.

use nodedb_array::types::ArrayId;
use nodedb_sql::ArrayAggVisitArgs;

use crate::bridge::envelope::PhysicalPlan;
use crate::types::TenantId;
use nodedb_physical::physical_plan::ClusterArrayOp;

use super::super::convert::ConvertContext;
use super::helpers::{decode_schema, load_entry, map_reducer};
use super::region::resolve_region;
use super::tile_keys::compute_slice_tile_keys;
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

pub(crate) fn convert_agg(
    args: ArrayAggVisitArgs<'_>,
    tenant_id: TenantId,
    ctx: &ConvertContext,
) -> crate::Result<Vec<PhysicalTask>> {
    let ArrayAggVisitArgs {
        name,
        attr,
        reducer,
        group_by_dim,
        slice,
        zone,
        temporal,
        physical,
    } = args;
    let entry = load_entry(name, tenant_id, ctx)?;
    let schema = decode_schema(&entry)?;

    let attr_idx = schema
        .attrs
        .iter()
        .position(|a| a.name == attr)
        .ok_or_else(|| crate::Error::PlanError {
            detail: format!("ARRAY_AGG: array '{name}' has no attr '{attr}'"),
        })? as u32;

    let group_by_dim_idx: i32 = match group_by_dim {
        None => -1,
        Some(dim) => schema
            .dims
            .iter()
            .position(|d| d.name == dim)
            .ok_or_else(|| crate::Error::PlanError {
                detail: format!("ARRAY_AGG: array '{name}' has no dim '{dim}'"),
            })? as i32,
    };

    let (system_time, valid_at_ms) =
        super::helpers::resolve_array_temporal(*temporal, "ARRAY_AGG")?;
    let region = resolve_region(name, slice, zone, &schema, &ctx.crs_context())?;
    let region_msgpack = match &region {
        Some(region) => {
            zerompk::to_msgpack_vec(region).map_err(|e| crate::Error::Serialization {
                format: "msgpack".into(),
                detail: format!("array region encode: {e}"),
            })?
        }
        None => Vec::new(),
    };
    let mapped = map_reducer(reducer);
    // A malformed histogram spec is refused here, before any shard runs it.
    mapped.engine().map_err(|e| crate::Error::PlanError {
        detail: format!("ARRAY_AGG: {e}"),
    })?;
    let aid = ArrayId::in_database(tenant_id, ctx.database_id, name);
    let vshard = ctx.collection_key(name).vshard();

    // Encode the reducer for the wire. The coordinator decodes it and sends
    // per-shard requests via ArrayShardAggReq.
    let reducer_msgpack =
        zerompk::to_msgpack_vec(&mapped).map_err(|e| crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!("array reducer encode: {e}"),
        })?;
    // The fan-out covers the shards that own a tile of the region's box.
    let box_ranges = region
        .as_ref()
        .map(|r| r.slice.dim_ranges.as_slice())
        .unwrap_or_default();
    let plan = PhysicalPlan::ClusterArray(ClusterArrayOp::Agg {
        array_id: aid,
        attr_idx,
        reducer_msgpack,
        group_by_dim: group_by_dim_idx,
        slice_tile_keys: compute_slice_tile_keys(&schema, box_ranges, entry.prefix_bits),
        prefix_bits: entry.prefix_bits,
        system_time,
        valid_at_ms,
        region_msgpack,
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
#[path = "aggregate_tests.rs"]
mod tests;
