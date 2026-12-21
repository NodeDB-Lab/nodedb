// SPDX-License-Identifier: BUSL-1.1

//! LATERAL outer-side resolution.
//!
//! A LATERAL task runs on the vShard that owns its inner collection, so the
//! Data Plane scans the inner side where its rows live. The outer side reads
//! another collection, or needs the coordinator (a set operation, a
//! post-processed body, a gather). It is materialized here on the vShards
//! that own it and embedded as a `ProviderScan` of its rows. Each ON
//! subquery of a LEFT LATERAL is materialized the same way.

use nodedb_physical::physical_plan::{PhysicalPlan, QueryOp};

use crate::control::server::exchange::full_scan::require_active_collection;
use crate::control::server::exchange::read_scope::ReadScope;
use crate::control::server::exchange::resolve::capture::DistributedReadCapture;
use crate::control::state::SharedState;

use super::entry::Resolved;
use super::post_process_arm::{ChildRows, materialize_child_rows, provider_scan_of_rows};

/// Resolve a `LateralTopK` / `LateralLoop` node.
///
/// The inner collection must exist and be active: the Data Plane scans it by
/// name, and a by-name scan of a missing collection answers no rows. An outer
/// plan that already holds its rows passes through unchanged. Any other outer
/// plan is materialized on the coordinator, and its rows replace it.
pub(super) async fn resolve_lateral_outer(
    state: &SharedState,
    ctx: ReadScope<'_>,
    captures: &mut Vec<DistributedReadCapture>,
    mut plan: PhysicalPlan,
) -> crate::Result<Resolved> {
    if let PhysicalPlan::Query(
        QueryOp::LateralTopK {
            outer_plan,
            inner_collection,
            on_subqueries,
            ..
        }
        | QueryOp::LateralLoop {
            outer_plan,
            inner_collection,
            on_subqueries,
            ..
        },
    ) = &mut plan
    {
        require_active_collection(
            state,
            ctx.database_id,
            ctx.tenant_id,
            inner_collection.as_str(),
        )?;
        materialize_rows_of(state, ctx, captures, outer_plan, "the outer side").await?;
        for on in on_subqueries.iter_mut() {
            materialize_rows_of(state, ctx, captures, &mut on.plan, "an ON subquery").await?;
        }
    }
    Ok(Resolved::Plan(Box::new(plan), Vec::new()))
}

/// Replace `side`, a plan the LATERAL join runs in process, with a
/// `ProviderScan` of its rows. A plan that already holds its rows stays.
/// `label` names the plan in the error.
async fn materialize_rows_of(
    state: &SharedState,
    ctx: ReadScope<'_>,
    captures: &mut Vec<DistributedReadCapture>,
    side: &mut PhysicalPlan,
    label: &str,
) -> crate::Result<()> {
    if let Some(name) = unfilled_provider(side) {
        // Provider rows are identity-scoped. They are filled before
        // resolution, where the request identity is live.
        return Err(crate::Error::Internal {
            detail: format!(
                "LATERAL: the relation '{name}' of {label} reached resolution without its rows"
            ),
        });
    }
    if holds_rows(side) {
        return Ok(());
    }
    let ChildRows { rows, sources } =
        materialize_child_rows(state, ctx, captures, side.clone()).await?;
    *side = provider_scan_of_rows(rows, sources);
    Ok(())
}

/// Whether `plan` is a `ProviderScan` that carries its rows, which runs on
/// any core.
fn holds_rows(plan: &PhysicalPlan) -> bool {
    matches!(plan, PhysicalPlan::Query(QueryOp::ProviderScan { .. }))
        && unfilled_provider(plan).is_none()
}

/// The relation name of a named `ProviderScan` whose rows are not filled.
/// A filled scan always holds an array header, even for zero rows.
fn unfilled_provider(plan: &PhysicalPlan) -> Option<&str> {
    match plan {
        PhysicalPlan::Query(QueryOp::ProviderScan {
            provider: Some(name),
            rows,
            ..
        }) if rows.is_empty() => Some(name),
        _ => None,
    }
}

#[cfg(test)]
#[path = "lateral_arm_tests.rs"]
mod tests;
