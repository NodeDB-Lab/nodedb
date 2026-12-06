// SPDX-License-Identifier: BUSL-1.1

//! Join sides the coordinator materializes before the join runs.
//!
//! A LATERAL join, or a tail over one, reads its outer side on the
//! coordinator. A LATERAL join's hash-join inner side that evaluates inner
//! SELECT-list entries reads every stored field and adds each entry's value.
//! Each such side lowers to its own plan and joins as an embedded input,
//! which the exchange resolver turns into rows.

use std::borrow::Cow;

use nodedb_sql::types::{JoinType, Projection, SqlExpr, SqlPlan};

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
pub(super) fn lateral_inner_tail(join_type: JoinType, plan: &SqlPlan) -> Option<SqlPlan> {
    if !crate::control::planner::computed_row_key::is_lateral_hash_inner(join_type, plan) {
        return None;
    }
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

/// Normalize the right child of an equi-correlated LATERAL hash join whose
/// inner SELECT list evaluates no expression.
///
/// That inner scan reads every stored field so join keys and renamed inner
/// columns stay available whether the join scans by collection name or embeds
/// under a temporal or transaction-snapshot scope. Non-LATERAL join sides stay
/// untouched so subquery projections (such as `IN (SELECT id AS k ...)`) keep
/// their exact projection semantics.
pub(super) fn lateral_inner_scan_all_fields<'a>(
    join_type: JoinType,
    plan: &'a SqlPlan,
) -> Cow<'a, SqlPlan> {
    if crate::control::planner::computed_row_key::is_lateral_hash_inner(join_type, plan) {
        let mut normalized = plan.clone();
        if let SqlPlan::Scan { projection, .. } = &mut normalized {
            projection.clear();
        }
        return Cow::Owned(normalized);
    }
    Cow::Borrowed(plan)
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

#[cfg(test)]
mod tests {
    use nodedb_sql::TemporalScope;
    use nodedb_sql::types::{BinaryOp, EngineType, SqlValue};

    use super::*;

    fn scan(alias: Option<&str>, projection: Vec<Projection>) -> SqlPlan {
        SqlPlan::Scan {
            collection: "orders".into(),
            alias: alias.map(str::to_string),
            engine: EngineType::DocumentStrict,
            filters: Vec::new(),
            projection,
            sort_keys: Vec::new(),
            limit: None,
            offset: 0,
            distinct: false,
            window_functions: Vec::new(),
            temporal: TemporalScope::default(),
        }
    }

    fn expr_entry(alias: &str) -> Projection {
        Projection::Computed {
            expr: SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Column {
                    table: None,
                    name: "n".into(),
                }),
                op: BinaryOp::Add,
                right: Box::new(SqlExpr::Literal(SqlValue::Int(1))),
            },
            alias: alias.into(),
        }
    }

    fn col_alias_entry(col: &str, alias: &str) -> Projection {
        Projection::Computed {
            expr: SqlExpr::Column {
                table: None,
                name: col.into(),
            },
            alias: alias.into(),
        }
    }

    #[test]
    fn non_lateral_join_sides_never_trigger_lateral_rewrites() {
        for join_type in [
            JoinType::Semi,
            JoinType::AntiNullAware,
            JoinType::Anti,
            JoinType::ScalarCross,
        ] {
            let side = scan(None, vec![expr_entry("v")]);
            assert!(lateral_inner_tail(join_type, &side).is_none());
            let kept = lateral_inner_scan_all_fields(join_type, &side);
            assert!(matches!(kept, Cow::Borrowed(_)));
            let SqlPlan::Scan { projection, .. } = kept.as_ref() else {
                unreachable!()
            };
            assert_eq!(projection.len(), 1);
        }
    }

    #[test]
    fn lateral_hash_inner_wraps_evaluated_and_clears_column_projections() {
        let evaluated = scan(Some("x"), vec![expr_entry("dbl")]);
        for join_type in [JoinType::Inner, JoinType::Left] {
            let tail = lateral_inner_tail(join_type, &evaluated)
                .expect("evaluated LATERAL inner must wrap in tail");
            assert!(matches!(
                tail,
                SqlPlan::Subquery { ref projection, .. }
                    if projection.len() == 2 && matches!(projection[0], Projection::Star)
            ));

            let renamed_col = scan(Some("x"), vec![col_alias_entry("amount", "a")]);
            assert!(lateral_inner_tail(join_type, &renamed_col).is_none());
            let cleared = lateral_inner_scan_all_fields(join_type, &renamed_col);
            let SqlPlan::Scan { projection, .. } = cleared.as_ref() else {
                unreachable!()
            };
            assert!(projection.is_empty());
        }
    }
}
