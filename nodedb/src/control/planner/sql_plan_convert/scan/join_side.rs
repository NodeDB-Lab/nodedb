// SPDX-License-Identifier: BUSL-1.1

//! Join sides the coordinator materializes before the join runs.
//!
//! A LATERAL join, or a tail over one, reads its outer side on the
//! coordinator. A LATERAL join's hash-join inner side that evaluates inner
//! SELECT-list entries reads every stored field and adds each entry's value.
//! Each such side lowers to its own plan and joins as an embedded input,
//! which the exchange resolver turns into rows.

use nodedb_sql::types::{Projection, SqlExpr, SqlPlan};

use crate::bridge::envelope::PhysicalPlan;
use crate::types::TenantId;

use super::super::convert::{ConvertContext, convert_one};

/// Whether `plan` emits a LATERAL join's rows, directly or through a tail.
pub(super) fn reads_lateral_rows(plan: &SqlPlan) -> bool {
    if matches!(plan, SqlPlan::LateralTopK(_) | SqlPlan::LateralLoop(_)) {
        return true;
    }
    if let SqlPlan::Subquery { input, .. } = plan {
        return reads_lateral_rows(input);
    }
    false
}

/// The tail a LATERAL hash-join inner side lowers to, when its SELECT list
/// holds an evaluated entry. The tail keeps every stored field and writes
/// each evaluated entry under its own key. `None` for any other side.
pub(super) fn lateral_inner_tail(plan: &SqlPlan) -> Option<SqlPlan> {
    let SqlPlan::Scan { projection, .. } = plan else {
        return None;
    };
    let evaluated: Vec<Projection> = projection
        .iter()
        .filter(|entry| {
            matches!(entry, Projection::Computed { expr, .. }
                if !matches!(expr, SqlExpr::Column { .. }))
        })
        .cloned()
        .collect();
    if evaluated.is_empty() {
        return None;
    }
    let mut scan = plan.clone();
    if let SqlPlan::Scan { projection, .. } = &mut scan {
        projection.clear();
    }
    let tail_projection = std::iter::once(Projection::Star).chain(evaluated).collect();
    Some(SqlPlan::Subquery {
        input: Box::new(scan),
        filters: Vec::new(),
        projection: tail_projection,
        window_functions: Vec::new(),
        sort_keys: Vec::new(),
        offset: 0,
        distinct: false,
        limit: None,
    })
}

/// `plan` lowered to the one physical plan a join embeds as a side. The
/// side is coordinator-local, so it is never broadcast to the cores.
pub(super) fn embedded_side(
    plan: &SqlPlan,
    tenant_id: TenantId,
    ctx: &ConvertContext,
) -> crate::Result<Box<PhysicalPlan>> {
    let mut tasks = convert_one(plan, tenant_id, ctx)?;
    match (tasks.len(), tasks.pop()) {
        (1, Some(task)) => Ok(Box::new(task.plan)),
        (count, _) => Err(crate::Error::PlanError {
            detail: format!(
                "a join side that reads {} lowers to {count} physical tasks; a join side \
                 must lower to one",
                plan.variant_name()
            ),
        }),
    }
}
