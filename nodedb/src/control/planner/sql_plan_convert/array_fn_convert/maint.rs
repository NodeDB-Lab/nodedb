// SPDX-License-Identifier: BUSL-1.1

//! ARRAY_FLUSH / ARRAY_COMPACT → `PhysicalPlan::ClusterArray(Flush/Compact)`.
//!
//! Each core holds the tiles of the vShards it owns. The plan fans the
//! maintenance out to every primary vShard, so every core that holds tiles
//! of the array runs it.

use nodedb_array::types::ArrayId;

use crate::bridge::envelope::PhysicalPlan;
use crate::types::TenantId;
use nodedb_physical::physical_plan::ClusterArrayOp;

use super::super::convert::ConvertContext;
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

pub(crate) fn convert_flush(
    name: &str,
    tenant_id: TenantId,
    ctx: &ConvertContext,
) -> crate::Result<Vec<PhysicalTask>> {
    let entry = super::helpers::load_entry(name, tenant_id, ctx)?;
    let aid = ArrayId::in_database(tenant_id, ctx.database_id, name);
    // Each shard's executor stamps the flush with its own node's WAL
    // frontier.
    let plan = PhysicalPlan::ClusterArray(ClusterArrayOp::Flush {
        array_id: aid,
        prefix_bits: entry.prefix_bits,
    });
    Ok(vec![task(name, tenant_id, ctx, plan)])
}

pub(crate) fn convert_compact(
    name: &str,
    tenant_id: TenantId,
    ctx: &ConvertContext,
) -> crate::Result<Vec<PhysicalTask>> {
    let entry = super::helpers::load_entry(name, tenant_id, ctx)?;
    let aid = ArrayId::in_database(tenant_id, ctx.database_id, name);
    let plan = PhysicalPlan::ClusterArray(ClusterArrayOp::Compact {
        array_id: aid,
        audit_retain_ms: entry.audit_retain_ms,
        prefix_bits: entry.prefix_bits,
    });
    Ok(vec![task(name, tenant_id, ctx, plan)])
}

fn task(name: &str, tenant_id: TenantId, ctx: &ConvertContext, plan: PhysicalPlan) -> PhysicalTask {
    PhysicalTask {
        tenant_id,
        vshard_id: ctx.collection_key(name).vshard(),
        database_id: ctx.database_id,
        plan,
        post_set_op: PostSetOp::None,
        txn_id: None,
    }
}

#[cfg(test)]
#[path = "maint_tests.rs"]
mod tests;
