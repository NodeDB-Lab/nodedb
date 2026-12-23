// SPDX-License-Identifier: BUSL-1.1

//! Resolve the declared columns a KV write re-types under, from the catalog.
//!
//! A KV op is built with its declared columns pending. They resolve here
//! before the write is journaled or dispatched, so the live write, its WAL
//! record and its replay re-type under one set of columns.

use nodedb_physical::physical_plan::{KvOp, MetaOp, PhysicalPlan};

use crate::control::state::SharedState;
use crate::types::TenantId;

/// Resolve, in place, every pending declared-column set `plan` carries, from
/// the committed catalog through the config pin cache. Each collection names
/// its own database. A set already resolved keeps its columns. Returns
/// whether any set changed.
pub fn resolve_kv_declared_columns(
    state: &SharedState,
    tenant_id: TenantId,
    plan: &mut PhysicalPlan,
) -> crate::Result<bool> {
    let mut resolve = |op: &mut KvOp| -> crate::Result<bool> {
        let Some((collection, slot)) = op.declared_columns_mut() else {
            return Ok(false);
        };
        if !slot.is_pending() {
            return Ok(false);
        }
        *slot = state.config_pins.kv_declared_columns(
            state.credentials.catalog(),
            tenant_id,
            collection,
        )?;
        Ok(true)
    };
    visit_kv_ops(plan, &mut resolve)
}

/// Run `visit` on every KV op `plan` holds, nested batches included.
/// Returns whether any visit reported a change.
fn visit_kv_ops(
    plan: &mut PhysicalPlan,
    visit: &mut dyn FnMut(&mut KvOp) -> crate::Result<bool>,
) -> crate::Result<bool> {
    match plan {
        PhysicalPlan::Kv(op) => visit(op),
        PhysicalPlan::Meta(
            MetaOp::TransactionBatch { plans, .. }
            | MetaOp::CalvinExecuteStatic { plans, .. }
            | MetaOp::CalvinStagePart { plans, .. }
            | MetaOp::CalvinExecuteActive { plans, .. },
        ) => {
            let mut changed = false;
            for nested in plans.iter_mut() {
                changed |= visit_kv_ops(nested, visit)?;
            }
            Ok(changed)
        }
        // A staged write's overlay value re-types under these columns, and
        // COMMIT logs that value.
        PhysicalPlan::Meta(MetaOp::StageWrite { plan, .. }) => visit_kv_ops(plan, visit),
        // A resolve part's plans only name the collections the transaction
        // wrote. The core reads no columns from them.
        // No other plan holds a KV write the core re-types.
        PhysicalPlan::Meta(_)
        | PhysicalPlan::Document(_)
        | PhysicalPlan::Vector(_)
        | PhysicalPlan::Graph(_)
        | PhysicalPlan::Text(_)
        | PhysicalPlan::Columnar(_)
        | PhysicalPlan::Timeseries(_)
        | PhysicalPlan::Spatial(_)
        | PhysicalPlan::Crdt(_)
        | PhysicalPlan::Query(_)
        | PhysicalPlan::Array(_)
        | PhysicalPlan::ClusterArray(_)
        | PhysicalPlan::ClusterEvent(_) => Ok(false),
    }
}

#[cfg(test)]
#[path = "kv_declared_columns_tests.rs"]
mod tests;
