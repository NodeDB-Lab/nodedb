// SPDX-License-Identifier: Apache-2.0

//! CTE scan-reference merging and post-processor wrapping for [`super::inline::inline_cte`].

use crate::types::{Filter, Projection, SortKey, SqlPlan, WindowSpec};

/// `true` if any projection entry is a computed expression (`price * qty AS
/// total`) rather than a bare column or star. A Control-Plane-computed entry
/// counts too: merging it into a scan body would drop the column the
/// Control Plane evaluates.
pub(super) fn has_computed_projection(projection: &[Projection]) -> bool {
    projection.iter().any(|p| {
        matches!(
            p,
            Projection::Computed { .. } | Projection::CpComputed { .. }
        )
    })
}

/// The outer constraints carried on a `Scan` that references the CTE by
/// name. `has_computed` is precomputed once so the sub-cases below don't
/// each re-walk `projection`.
#[derive(Clone, Copy)]
pub(super) struct ScanRef<'a> {
    pub filters: &'a Vec<Filter>,
    pub projection: &'a Vec<Projection>,
    pub sort_keys: &'a Vec<SortKey>,
    pub limit: Option<usize>,
    pub offset: usize,
    pub distinct: bool,
    pub window_functions: &'a Vec<WindowSpec>,
    pub has_computed: bool,
}

impl ScanRef<'_> {
    /// No filter, sort, limit, offset, distinct, window, or computed entry —
    /// the outer reference adds nothing the body's output schema doesn't
    /// already answer.
    /// A column read over a star of merged rows is an exception: those rows
    /// key it `relation.column`, and no catalog lists the undeclared fields of
    /// a schemaless relation. A tail over the rows finds it by its bare name.
    fn is_unconstrained(&self, body: &SqlPlan) -> bool {
        let names_column = self
            .projection
            .iter()
            .any(|item| matches!(item, Projection::Column(_)));
        !(names_column && crate::planner::select::emits_merged_star(body))
            && self.filters.is_empty()
            && self.sort_keys.is_empty()
            && self.limit.is_none()
            && !self.distinct
            && self.offset == 0
            && self.window_functions.is_empty()
            && !self.has_computed
    }
}

/// Whether [`super::inline::inline_cte`] replaces `plan` with `body`, the
/// body of `cte_name`, unchanged.
///
/// That is an unconstrained `Scan` of `cte_name`. Its columns then read the
/// body's own rows, so each one resolves through the body's output schema.
pub fn reads_cte_body_unchanged(plan: &SqlPlan, cte_name: &str, body: &SqlPlan) -> bool {
    match plan {
        SqlPlan::Scan {
            collection,
            filters,
            projection,
            sort_keys,
            limit,
            offset,
            distinct,
            window_functions,
            ..
        } if collection == cte_name => ScanRef {
            filters,
            projection,
            sort_keys,
            limit: *limit,
            offset: *offset,
            distinct: *distinct,
            window_functions,
            has_computed: has_computed_projection(projection),
        }
        .is_unconstrained(body),
        _ => false,
    }
}

/// `body` as a tail around its relation reads it. A body that can emit the
/// rows of a join states that the name of the relation ends their qualifiers.
pub(super) fn body_of_named_relation(body: SqlPlan) -> SqlPlan {
    match body {
        SqlPlan::Join { .. }
        | SqlPlan::LateralTopK(_)
        | SqlPlan::LateralLoop(_)
        | SqlPlan::Union { .. }
        | SqlPlan::Intersect { .. }
        | SqlPlan::Except { .. }
        | SqlPlan::Subquery { .. }
        | SqlPlan::Cte(_) => crate::planner::select::named_rows(body),
        body => body,
    }
}

/// Wrap `input` in a `Subquery` post-processor carrying the outer
/// constraints that `input` has no slot for.
///
/// `input` is the body of a named relation, and the outer query reads its
/// columns without the qualifiers of a join inside it.
fn wrap_in_subquery(input: SqlPlan, filters: Vec<Filter>, outer: ScanRef<'_>) -> SqlPlan {
    let input = body_of_named_relation(input);
    SqlPlan::Subquery {
        input: Box::new(input),
        filters,
        projection: outer.projection.clone(),
        window_functions: outer.window_functions.clone(),
        sort_keys: outer.sort_keys.clone(),
        offset: outer.offset,
        distinct: outer.distinct,
        limit: outer.limit,
    }
}

/// Resolve a CTE reference for a `Scan { collection: cte_name, .. }` node,
/// merging the outer constraints onto `cte_plan` as far as its body kind
/// can carry them.
pub(super) fn inline_cte_scan_ref(outer: ScanRef<'_>, cte_plan: &SqlPlan) -> SqlPlan {
    // A column-only projection resolves by the body's output schema.
    if outer.is_unconstrained(cte_plan) {
        return cte_plan.clone();
    }

    if let Some(merged) = merge_into_scan_body(outer, cte_plan) {
        return merged;
    }

    if let Some(merged) = merge_into_vector_search_body(outer, cte_plan) {
        return merged;
    }

    // Any other body (Aggregate, Join, TextSearch, HybridSearch,
    // SparseSearch, SpatialScan, MultiVectorSearch, a constrained Scan,
    // ...) has no slot for the outer constraints reaching this point — the
    // unconstrained case already returned at the top of the function. Apply
    // them over the body's materialized rows in a `Subquery`
    // post-processor, which evaluates computed columns and window
    // functions itself.
    wrap_in_subquery(cte_plan.clone(), outer.filters.clone(), outer)
}

/// A plain filtered `Scan` body takes every outer constraint. A body that
/// limits, offsets, dedups, orders, computes, or windows changes which rows
/// the outer constraints see if they merge into it: an outer WHERE inside an
/// inner LIMIT changes the cut, and an inner `qty AS x` alias replaced by the
/// outer projection makes `x` NULL.
fn merge_into_scan_body(outer: ScanRef<'_>, cte_plan: &SqlPlan) -> Option<SqlPlan> {
    let SqlPlan::Scan {
        collection: inner_col,
        alias: inner_alias,
        engine: inner_eng,
        filters: inner_f,
        projection: inner_p,
        sort_keys: inner_s,
        limit: inner_l,
        offset: inner_o,
        distinct: inner_d,
        window_functions: inner_w,
        temporal: inner_t,
    } = cte_plan
    else {
        return None;
    };
    if has_computed_projection(inner_p)
        || !inner_w.is_empty()
        || inner_l.is_some()
        || *inner_o != 0
        || *inner_d
        || !inner_s.is_empty()
    {
        return None;
    }

    let mut merged_filters = inner_f.clone();
    merged_filters.extend(outer.filters.iter().cloned());
    Some(SqlPlan::Scan {
        collection: inner_col.clone(),
        alias: inner_alias.clone(),
        engine: *inner_eng,
        filters: merged_filters,
        // A named outer projection overrides the inner one. An empty or
        // star-only outer projection inherits the CTE's own column list, so
        // `SELECT * FROM (SELECT a FROM t)` emits `a` alone.
        projection: if outer
            .projection
            .iter()
            .all(|p| matches!(p, Projection::Star | Projection::QualifiedStar(_)))
        {
            inner_p.clone()
        } else {
            outer.projection.clone()
        },
        sort_keys: outer.sort_keys.clone(),
        limit: outer.limit,
        offset: outer.offset,
        distinct: outer.distinct,
        window_functions: outer.window_functions.clone(),
        temporal: *inner_t,
    })
}

/// A k-NN body carries its own top-k. When nothing reorders or filters the
/// result and the outer projection is column-only, an unordered `LIMIT` folds
/// into `top_k` and the projection rides along. Any outer `WHERE` must run AFTER
/// the inner `LIMIT` / `top_k` cut rather than merging into the search engine
/// filter, and any `ORDER BY` / `OFFSET` / `DISTINCT` / computed projection /
/// window function likewise runs in a `Subquery` post-processor over the k rows.
fn merge_into_vector_search_body(outer: ScanRef<'_>, cte_plan: &SqlPlan) -> Option<SqlPlan> {
    if !matches!(cte_plan, SqlPlan::VectorSearch { .. }) || !outer.filters.is_empty() {
        return None;
    }

    let needs_reorder = !outer.sort_keys.is_empty()
        || outer.offset > 0
        || outer.distinct
        || outer.has_computed
        || !outer.window_functions.is_empty();
    if needs_reorder {
        return Some(wrap_in_subquery(cte_plan.clone(), Vec::new(), outer));
    }
    let mut leaf = cte_plan.clone();
    if let SqlPlan::VectorSearch {
        projection: body_projection,
        top_k,
        ..
    } = &mut leaf
    {
        if !outer.projection.is_empty()
            && !outer
                .projection
                .iter()
                .all(|p| matches!(p, Projection::Star | Projection::QualifiedStar(_)))
        {
            body_projection.clone_from(outer.projection);
        }
        if let Some(outer_limit) = outer.limit {
            *top_k = Some(top_k.map_or(outer_limit, |current| current.min(outer_limit)));
        }
    }
    Some(leaf)
}
