// SPDX-License-Identifier: BUSL-1.1

//! ARRAY_ELEMENTWISE → `PhysicalPlan::ClusterArray(ClusterArrayOp::Elementwise)`.
//!
//! A cell routes by its tile key, and the tile key is a function of the
//! schema's dims and tile extents alone. Two arrays with one schema hash and
//! one `prefix_bits` therefore place each coordinate's cells on one shard,
//! and every shard pairs its own cells. Arrays whose routing differs keep a
//! coordinate's two cells on different shards, so they are refused.

use nodedb_array::types::ArrayId;
use nodedb_sql::temporal::TemporalScope;
use nodedb_sql::types_array::ArrayBinaryOpAst;

use crate::bridge::envelope::PhysicalPlan;
use crate::types::TenantId;
use nodedb_physical::physical_plan::ClusterArrayOp;

use super::super::convert::ConvertContext;
use super::helpers::{decode_schema, load_entry, map_binary_op};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

/// One `ARRAY_ELEMENTWISE` call as the planner names it.
pub(crate) struct ElementwiseCall<'a> {
    pub left_name: &'a str,
    pub right_name: &'a str,
    pub op: ArrayBinaryOpAst,
    pub attr: &'a str,
    /// The `AS OF` scope both operands are read at.
    pub temporal: TemporalScope,
}

pub(crate) fn convert_elementwise(
    call: ElementwiseCall<'_>,
    tenant_id: TenantId,
    ctx: &ConvertContext,
) -> crate::Result<Vec<PhysicalTask>> {
    let ElementwiseCall {
        left_name,
        right_name,
        op,
        attr,
        temporal,
    } = call;
    let (system_time, valid_at_ms) =
        super::helpers::resolve_array_temporal(temporal, "ARRAY_ELEMENTWISE")?;
    let lentry = load_entry(left_name, tenant_id, ctx)?;
    let rentry = load_entry(right_name, tenant_id, ctx)?;
    let lschema = decode_schema(&lentry)?;
    let rschema = decode_schema(&rentry)?;
    if lentry.schema_hash != rentry.schema_hash {
        return Err(crate::Error::PlanError {
            detail: format!(
                "ARRAY_ELEMENTWISE: arrays '{left_name}' and '{right_name}' have different \
                 schemas; both need the same dims, attrs, tile extents and orders"
            ),
        });
    }
    if lentry.prefix_bits != rentry.prefix_bits {
        return Err(crate::Error::PlanError {
            detail: format!(
                "ARRAY_ELEMENTWISE: arrays '{left_name}' (prefix_bits {}) and '{right_name}' \
                 (prefix_bits {}) route their tiles differently; create both with the same \
                 prefix_bits",
                lentry.prefix_bits, rentry.prefix_bits
            ),
        });
    }
    let attr_idx = lschema
        .attrs
        .iter()
        .position(|a| a.name == attr)
        .ok_or_else(|| crate::Error::PlanError {
            detail: format!("ARRAY_ELEMENTWISE: array '{left_name}' has no attr '{attr}'"),
        })? as u32;
    if !rschema.attrs.iter().any(|a| a.name == attr) {
        return Err(crate::Error::PlanError {
            detail: format!("ARRAY_ELEMENTWISE: array '{right_name}' has no attr '{attr}'"),
        });
    }
    let left = ArrayId::in_database(tenant_id, ctx.database_id, left_name);
    let right = ArrayId::in_database(tenant_id, ctx.database_id, right_name);
    let vshard = ctx.collection_key(left_name).vshard();
    let op = map_binary_op(op);
    let plan = PhysicalPlan::ClusterArray(ClusterArrayOp::Elementwise {
        left,
        right,
        op,
        attr_idx,
        prefix_bits: lentry.prefix_bits,
        system_time,
        valid_at_ms,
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
#[path = "elementwise_tests.rs"]
mod tests;
