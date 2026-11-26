// SPDX-License-Identifier: Apache-2.0

//! Relational tail for plans that cannot absorb ORDER BY / LIMIT / OFFSET.
//!
//! Most plan variants carry their own sort keys and row bound. The ones that
//! do not — search plans ranked by relevance, joins, lateral loops — used to
//! have the clause silently dropped, answering a bounded, ordered query with
//! unbounded rows in whatever order the engine produced. Wrapping them in
//! [`SqlPlan::Subquery`] routes the clause through the same
//! materialize-then-post-process node derived tables already use.
//!
//! A tail can only sort by a column the body still emits. A body that narrows
//! its rows to the SELECT list (`SELECT a.name … ORDER BY a.rank`) would drop
//! the sort column before the tail ever sees it, so the body is widened to
//! keep it and the tail carries the original projection to strip it again —
//! the tail projects *after* it sorts, so the narrowing costs nothing.

use crate::error::{Result, SqlError};
use crate::planner::qualified_name;
use crate::types::{
    DocumentIndexLookupPlan, HybridSearchPlan, HybridSearchTriplePlan, LateralLoopPlan,
    LateralTopKPlan, RangeScanPlan, RecursiveScanPlan, TextSearchPlan, TimeseriesScanPlan,
};
use crate::types::{Projection, SortKey, SqlExpr, SqlPlan};

/// Wrap `input` in a post-processing node that applies `sort_keys`, `offset`
/// and `limit` over its materialized rows, in that order.
///
/// Filters are left empty so the body's own predicates pass through untouched.
/// The projection is empty unless the body had to be widened to keep a sort
/// column, in which case it is the body's original projection.
pub(in crate::planner::select) fn post_process(
    input: SqlPlan,
    sort_keys: Vec<SortKey>,
    limit: Option<usize>,
    offset: usize,
) -> Result<SqlPlan> {
    let mut input = input;
    let projection = retain_sort_columns(&mut input, &sort_keys)?;
    Ok(SqlPlan::Subquery {
        input: Box::new(input),
        filters: Vec::new(),
        projection,
        // The body keeps its own window specs; the tail evaluates none.
        window_functions: Vec::new(),
        sort_keys,
        offset,
        distinct: false,
        limit,
    })
}

/// Make every sort-key column survive `input`'s own projection.
///
/// Returns the projection the tail must apply: empty when the body already
/// emits every sort column (nothing was added, so nothing needs stripping),
/// otherwise the body's projection as it stood before widening.
///
/// A join or a LATERAL join emits merged rows, which carry every field of
/// every side. Under a computed sort key such a body keeps all of them, and
/// the tail sorts by the expression and then projects the SELECT list.
fn retain_sort_columns(input: &mut SqlPlan, sort_keys: &[SortKey]) -> Result<Vec<Projection>> {
    if sort_keys.is_empty() {
        return Ok(Vec::new());
    }
    let variant = input.variant_name();
    let merged_rows = matches!(
        input,
        SqlPlan::Join { .. } | SqlPlan::LateralTopK(_) | SqlPlan::LateralLoop(_)
    );

    let Some(projection) = body_projection_mut(input) else {
        // No SELECT-list projection to narrow rows with — every column the
        // body produces reaches the tail.
        return Ok(Vec::new());
    };
    // An empty or star projection keeps every column.
    if projection.is_empty()
        || projection
            .iter()
            .any(|p| matches!(p, Projection::Star | Projection::QualifiedStar(_)))
    {
        return Ok(Vec::new());
    }

    let original = projection.clone();
    let mut widened = false;
    for key in sort_keys {
        match &key.expr {
            SqlExpr::Column { table, name } => {
                if !projects_column(&original, table.as_deref(), name) {
                    projection.push(Projection::Column(qualified_name(table.as_deref(), name)));
                    widened = true;
                }
            }
            // Merged rows keep every field once the body drops its SELECT
            // list, and the tail evaluates the expression over them.
            _ if merged_rows => {
                projection.clear();
                return Ok(original);
            }
            // A computed sort expression's column references cannot be
            // enumerated here, so there is no way to prove they survive a
            // narrowing body. Reject rather than sort by a value that
            // resolves to NULL on every row and leaves the rows in whatever
            // order the body produced.
            _ => {
                return Err(SqlError::Unsupported {
                    detail: format!(
                        "ORDER BY over a computed expression on a {variant} plan whose \
                         projection narrows the row; project the sort expression's columns \
                         in the SELECT list"
                    ),
                });
            }
        }
    }

    Ok(if widened {
        read_evaluated_values(original)
    } else {
        Vec::new()
    })
}

/// `projection`, which a body below still evaluates, with each evaluated
/// entry reading the value the body wrote under its alias.
///
/// The body's rows hold each entry's value, not every column the entry
/// reads. So a tail that restates the list reads the value and never
/// evaluates the entry again. A renamed column reads its source column,
/// which the body keeps. A Control-Plane entry evaluates after the rows
/// return.
pub(in crate::planner::select) fn read_evaluated_values(
    projection: Vec<Projection>,
) -> Vec<Projection> {
    projection
        .into_iter()
        .map(|entry| match entry {
            Projection::Computed {
                expr: SqlExpr::Column { .. },
                ..
            }
            | Projection::Column(_)
            | Projection::CpComputed { .. }
            | Projection::Star
            | Projection::QualifiedStar(_) => entry,
            Projection::Computed { alias, .. } => Projection::Computed {
                expr: SqlExpr::Column {
                    table: None,
                    name: alias.clone(),
                },
                alias,
            },
        })
        .collect()
}

/// Whether `projection` already emits the column `table.name`, under either its
/// own name or a computed alias.
fn projects_column(projection: &[Projection], table: Option<&str>, name: &str) -> bool {
    let qualified = qualified_name(table, name);
    projection.iter().any(|p| match p {
        Projection::Column(projected) => {
            projected.eq_ignore_ascii_case(&qualified) || bare(projected).eq_ignore_ascii_case(name)
        }
        Projection::Computed { alias, .. } | Projection::CpComputed { alias, .. } => {
            alias.eq_ignore_ascii_case(name)
        }
        Projection::Star | Projection::QualifiedStar(_) => true,
    })
}

/// The column name without its table qualifier.
fn bare(name: &str) -> &str {
    name.rsplit('.').next().unwrap_or(name)
}

/// The SELECT-list projection a plan narrows its rows with, when it has one.
///
/// `None` means the variant emits whatever columns its source produced, so a
/// sort key cannot be projected away.
fn body_projection_mut(plan: &mut SqlPlan) -> Option<&mut Vec<Projection>> {
    match plan {
        SqlPlan::Scan { projection, .. }
        | SqlPlan::Join { projection, .. }
        | SqlPlan::PointGet { projection, .. }
        | SqlPlan::RangeScan(RangeScanPlan { projection, .. })
        | SqlPlan::DocumentIndexLookup(DocumentIndexLookupPlan { projection, .. })
        | SqlPlan::TimeseriesScan(TimeseriesScanPlan { projection, .. })
        | SqlPlan::VectorSearch { projection, .. }
        | SqlPlan::MultiVectorSearch { projection, .. }
        | SqlPlan::SparseSearch { projection, .. }
        | SqlPlan::TextSearch(TextSearchPlan { projection, .. })
        | SqlPlan::HybridSearch(HybridSearchPlan { projection, .. })
        | SqlPlan::HybridSearchTriple(HybridSearchTriplePlan { projection, .. })
        | SqlPlan::SpatialScan { projection, .. }
        | SqlPlan::RecursiveScan(RecursiveScanPlan { projection, .. })
        | SqlPlan::LateralTopK(LateralTopKPlan { projection, .. })
        | SqlPlan::LateralLoop(LateralLoopPlan { projection, .. })
        | SqlPlan::Subquery { projection, .. } => Some(projection),
        _ => None,
    }
}
