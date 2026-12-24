// SPDX-License-Identifier: Apache-2.0

//! Full-plan tree traversal substituting session scalar functions.

use nodedb_crs::CrsContext;
use nodedb_query::functions::SessionEvalContext;

use super::expr::{
    resolve_aggregates, resolve_assignments, resolve_filters, resolve_projections,
    resolve_session_expr, resolve_sort_keys, resolve_windows,
};
use super::recursive_ast::resolve_recursive_value;
use crate::types::{
    CtePlan, DocumentIndexLookupPlan, HybridSearchPlan, HybridSearchTriplePlan, InsertPlan,
    KvInsertPlan, LateralLoopPlan, LateralTopKPlan, MergePlan, MergePlanAction, MergePlanClause,
    RangeScanPlan, RecursiveScanPlan, ResolvedReturning, SqlPlan, TextSearchPlan,
    TimeseriesIngestPlan, TimeseriesScanPlan, UpsertPlan, VectorPrimaryDeletePlan,
    VectorPrimaryInsertPlan, VectorPrimaryUpdatePlan,
};

/// Substitute session functions across all expressions held by `plan`.
///
/// Returns `true` when any expression inside `plan` was replaced.
pub(crate) fn resolve_session_in_plan_mut(
    plan: &mut SqlPlan,
    session: &SessionEvalContext,
    crs: &CrsContext<'_>,
) -> bool {
    match plan {
        SqlPlan::ConstantResult { .. }
        | SqlPlan::Truncate { .. }
        | SqlPlan::VectorPrimaryTruncate(_)
        | SqlPlan::CreateArray(_)
        | SqlPlan::DropArray { .. }
        | SqlPlan::AlterArray(_)
        | SqlPlan::InsertArray(_)
        | SqlPlan::DeleteArray(_)
        | SqlPlan::ArraySlice(_)
        | SqlPlan::ArrayAgg(_)
        | SqlPlan::ArrayElementwise(_)
        | SqlPlan::ArrayFlush { .. }
        | SqlPlan::ArrayCompact { .. }
        | SqlPlan::CreateIndex(_)
        | SqlPlan::DropIndex(_) => false,
        SqlPlan::Scan {
            filters,
            projection,
            sort_keys,
            window_functions,
            ..
        } => {
            resolve_filters(filters, session, crs)
                | resolve_projections(projection, session, crs)
                | resolve_sort_keys(sort_keys, session, crs)
                | resolve_windows(window_functions, session, crs)
        }
        SqlPlan::PointGet { projection, .. } => resolve_projections(projection, session, crs),
        SqlPlan::DocumentIndexLookup(DocumentIndexLookupPlan {
            filters,
            projection,
            sort_keys,
            window_functions,
            ..
        }) => {
            resolve_filters(filters, session, crs)
                | resolve_projections(projection, session, crs)
                | resolve_sort_keys(sort_keys, session, crs)
                | resolve_windows(window_functions, session, crs)
        }
        SqlPlan::RangeScan(RangeScanPlan { projection, .. }) => {
            resolve_projections(projection, session, crs)
        }
        SqlPlan::Insert(InsertPlan { returning, .. })
        | SqlPlan::TimeseriesIngest(TimeseriesIngestPlan { returning, .. }) => {
            resolve_returning(returning.as_mut(), session, crs)
        }
        SqlPlan::KvInsert(KvInsertPlan {
            returning,
            on_conflict_updates,
            volatile_defaults,
            ..
        }) => {
            let changed = resolve_assignments(on_conflict_updates, session, crs);
            *volatile_defaults |= changed;
            changed | resolve_returning(returning.as_mut(), session, crs)
        }
        SqlPlan::Upsert(UpsertPlan {
            returning,
            on_conflict_updates,
            volatile_defaults,
            ..
        }) => {
            let changed = resolve_assignments(on_conflict_updates, session, crs);
            *volatile_defaults |= changed;
            changed | resolve_returning(returning.as_mut(), session, crs)
        }
        SqlPlan::VectorPrimaryInsert(VectorPrimaryInsertPlan {
            returning,
            on_conflict_updates,
            volatile_defaults,
            ..
        }) => {
            let changed = resolve_assignments(on_conflict_updates, session, crs);
            *volatile_defaults |= changed;
            changed | resolve_returning(returning.as_mut(), session, crs)
        }
        SqlPlan::InsertSelect {
            returning,
            source,
            column_map,
            ..
        } => {
            resolve_session_in_plan_mut(source, session, crs)
                | resolve_assignments(column_map, session, crs)
                | resolve_returning(returning.as_mut(), session, crs)
        }
        SqlPlan::Update {
            assignments,
            filters,
            returning,
            volatile_defaults,
            selection_query,
            ..
        } => {
            let assigns_changed = resolve_assignments(assignments, session, crs);
            *volatile_defaults |= assigns_changed;
            assigns_changed
                | resolve_filters(filters, session, crs)
                | resolve_returning(returning.as_mut(), session, crs)
                | selection_query
                    .as_mut()
                    .is_some_and(|sq| resolve_session_in_plan_mut(&mut sq.query, session, crs))
        }
        SqlPlan::VectorPrimaryUpdate(VectorPrimaryUpdatePlan {
            assignments,
            filters,
            returning,
            volatile_defaults,
            selection_query,
            ..
        }) => {
            let assigns_changed = resolve_assignments(assignments, session, crs);
            *volatile_defaults |= assigns_changed;
            assigns_changed
                | resolve_filters(filters, session, crs)
                | resolve_returning(returning.as_mut(), session, crs)
                | selection_query
                    .as_mut()
                    .is_some_and(|sq| resolve_session_in_plan_mut(&mut sq.query, session, crs))
        }
        SqlPlan::UpdateFrom {
            source,
            assignments,
            target_filters,
            returning,
            ..
        } => {
            resolve_session_in_plan_mut(source, session, crs)
                | resolve_assignments(assignments, session, crs)
                | resolve_filters(target_filters, session, crs)
                | resolve_returning(returning.as_mut(), session, crs)
        }
        SqlPlan::Delete {
            returning,
            filters,
            selection_query,
            ..
        }
        | SqlPlan::VectorPrimaryDelete(VectorPrimaryDeletePlan {
            returning,
            filters,
            selection_query,
            ..
        }) => {
            resolve_filters(filters, session, crs)
                | resolve_returning(returning.as_mut(), session, crs)
                | selection_query
                    .as_mut()
                    .is_some_and(|sq| resolve_session_in_plan_mut(&mut sq.query, session, crs))
        }
        SqlPlan::Join {
            left,
            right,
            condition,
            projection,
            filters,
            ..
        } => {
            resolve_session_in_plan_mut(left, session, crs)
                | resolve_session_in_plan_mut(right, session, crs)
                | condition
                    .as_mut()
                    .is_some_and(|expr| resolve_session_expr(expr, session, crs))
                | resolve_projections(projection, session, crs)
                | resolve_filters(filters, session, crs)
        }
        SqlPlan::Aggregate {
            input,
            group_by,
            aggregates,
            having,
            sort_keys,
            ..
        } => {
            let mut changed = resolve_session_in_plan_mut(input, session, crs);
            for expr in group_by.iter_mut() {
                changed |= resolve_session_expr(expr, session, crs);
            }
            changed
                | resolve_aggregates(aggregates, session, crs)
                | resolve_filters(having, session, crs)
                | resolve_sort_keys(sort_keys, session, crs)
        }
        SqlPlan::TimeseriesScan(TimeseriesScanPlan {
            aggregates,
            filters,
            having,
            projection,
            sort_keys,
            group_keys,
            ..
        }) => {
            let mut changed = resolve_aggregates(aggregates, session, crs)
                | resolve_filters(filters, session, crs)
                | resolve_filters(having, session, crs)
                | resolve_projections(projection, session, crs)
                | resolve_sort_keys(sort_keys, session, crs);
            for expr in group_keys.iter_mut() {
                changed |= resolve_session_expr(expr, session, crs);
            }
            changed
        }
        SqlPlan::VectorSearch {
            filters,
            projection,
            ..
        }
        | SqlPlan::SparseSearch {
            filters,
            projection,
            ..
        } => resolve_filters(filters, session, crs) | resolve_projections(projection, session, crs),
        SqlPlan::MultiVectorSearch { projection, .. } => {
            resolve_projections(projection, session, crs)
        }
        SqlPlan::TextSearch(TextSearchPlan {
            filters,
            projection,
            ..
        }) => {
            resolve_filters(filters, session, crs) | resolve_projections(projection, session, crs)
        }
        SqlPlan::HybridSearch(HybridSearchPlan {
            filters,
            projection,
            ..
        }) => {
            resolve_filters(filters, session, crs) | resolve_projections(projection, session, crs)
        }
        SqlPlan::HybridSearchTriple(HybridSearchTriplePlan {
            filters,
            projection,
            ..
        }) => {
            resolve_filters(filters, session, crs) | resolve_projections(projection, session, crs)
        }
        SqlPlan::SpatialScan {
            attribute_filters,
            projection,
            ..
        } => {
            resolve_filters(attribute_filters, session, crs)
                | resolve_projections(projection, session, crs)
        }
        SqlPlan::Union { inputs, .. } => {
            let mut changed = false;
            for input in inputs.iter_mut() {
                changed |= resolve_session_in_plan_mut(input, session, crs);
            }
            changed
        }
        SqlPlan::Intersect { left, right, .. } | SqlPlan::Except { left, right, .. } => {
            resolve_session_in_plan_mut(left, session, crs)
                | resolve_session_in_plan_mut(right, session, crs)
        }
        SqlPlan::RecursiveScan(RecursiveScanPlan {
            base_filters,
            recursive_filters,
            projection,
            step,
            ..
        }) => {
            resolve_filters(base_filters, session, crs)
                | resolve_filters(recursive_filters, session, crs)
                | resolve_projections(projection, session, crs)
                | resolve_filters(&mut step.filters, session, crs)
                | resolve_projections(&mut step.projection, session, crs)
        }
        SqlPlan::RecursiveValue(rv) => resolve_recursive_value(rv, session, crs),
        SqlPlan::Cte(CtePlan { definitions, outer }) => {
            let mut changed = false;
            for (_, def_plan) in definitions.iter_mut() {
                changed |= resolve_session_in_plan_mut(def_plan, session, crs);
            }
            changed | resolve_session_in_plan_mut(outer, session, crs)
        }
        SqlPlan::Subquery {
            input,
            filters,
            projection,
            window_functions,
            sort_keys,
            ..
        } => {
            resolve_session_in_plan_mut(input, session, crs)
                | resolve_filters(filters, session, crs)
                | resolve_projections(projection, session, crs)
                | resolve_windows(window_functions, session, crs)
                | resolve_sort_keys(sort_keys, session, crs)
        }
        SqlPlan::Merge(MergePlan {
            source,
            clauses,
            returning,
            ..
        }) => {
            resolve_session_in_plan_mut(source, session, crs)
                | resolve_merge_clauses(clauses, session, crs)
                | resolve_returning(returning.as_mut(), session, crs)
        }
        SqlPlan::LateralTopK(LateralTopKPlan {
            outer,
            inner_projection,
            inner_filters,
            inner_order_by,
            projection,
            join_filters,
            on_subqueries,
            ..
        }) => {
            let mut changed = resolve_session_in_plan_mut(outer, session, crs)
                | resolve_projections(inner_projection, session, crs)
                | resolve_filters(inner_filters, session, crs)
                | resolve_sort_keys(inner_order_by, session, crs)
                | resolve_projections(projection, session, crs)
                | resolve_filters(join_filters, session, crs);
            for on in on_subqueries.iter_mut() {
                changed |= resolve_session_in_plan_mut(&mut on.plan, session, crs)
                    | resolve_filters(&mut on.filters, session, crs);
            }
            changed
        }
        SqlPlan::LateralLoop(LateralLoopPlan {
            outer,
            inner,
            projection,
            join_filters,
            on_subqueries,
            ..
        }) => {
            let mut changed = resolve_session_in_plan_mut(outer, session, crs)
                | resolve_session_in_plan_mut(inner, session, crs)
                | resolve_projections(projection, session, crs)
                | resolve_filters(join_filters, session, crs);
            for on in on_subqueries.iter_mut() {
                changed |= resolve_session_in_plan_mut(&mut on.plan, session, crs)
                    | resolve_filters(&mut on.filters, session, crs);
            }
            changed
        }
    }
}

fn resolve_returning(
    returning: Option<&mut ResolvedReturning>,
    session: &SessionEvalContext,
    crs: &CrsContext<'_>,
) -> bool {
    let Some(ret) = returning else {
        return false;
    };
    let changed = resolve_projections(&mut ret.projection, session, crs);
    if changed && let Ok(spec) = crate::planner::returning::returning_spec(&ret.projection) {
        ret.spec = spec;
    }
    changed
}

fn resolve_merge_clauses(
    clauses: &mut [MergePlanClause],
    session: &SessionEvalContext,
    crs: &CrsContext<'_>,
) -> bool {
    let mut changed = false;
    for clause in clauses.iter_mut() {
        changed |= resolve_filters(&mut clause.extra_predicate, session, crs);
        match &mut clause.action {
            MergePlanAction::Update { assignments } => {
                changed |= resolve_assignments(assignments, session, crs);
            }
            MergePlanAction::Insert { values, .. } => {
                for expr in values.iter_mut() {
                    changed |= resolve_session_expr(expr, session, crs);
                }
            }
            MergePlanAction::Delete | MergePlanAction::DoNothing => {}
        }
    }
    changed
}
