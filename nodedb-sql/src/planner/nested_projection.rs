// SPDX-License-Identifier: Apache-2.0

//! Evaluated SELECT-list items beside a star in a nested query.
//!
//! A document or timeseries scan emits whole rows beside a star and evaluates
//! nothing, so its evaluated items are [`Projection::CpComputed`]. The
//! Control Plane evaluates such an item over the rows the statement returns.
//! A nested query returns its rows to an enclosing query, which filters,
//! sorts, joins or aggregates them first and reads each item by name. So in a
//! nested query a [`SqlPlan::Subquery`] tail evaluates the items over the
//! scan's rows, and every reader finds the values in the rows.

use crate::types::{
    CtePlan, DocumentIndexLookupPlan, Projection, RangeScanPlan, SortKey, SqlPlan,
    TimeseriesScanPlan, WindowSpec,
};

/// `plan`, the plan of a nested query, with each Control-Plane item of its
/// output evaluated in a tail over the rows it reads.
///
/// A plan with no such item returns unchanged.
pub(crate) fn evaluate_in_nested_rows(plan: SqlPlan) -> SqlPlan {
    match plan {
        SqlPlan::Cte(CtePlan { definitions, outer }) => SqlPlan::Cte(CtePlan {
            definitions,
            outer: Box::new(evaluate_in_nested_rows(*outer)),
        }),
        SqlPlan::Subquery {
            input,
            filters,
            projection,
            window_functions,
            sort_keys,
            offset,
            distinct,
            limit,
        } => {
            // A tail that evaluates its own items reads whole rows.
            let input = if holds_cp_entry(&projection) {
                match split_read(*input) {
                    Read::Split { leaf, .. } => leaf,
                    Read::Whole(plan) => evaluate_in_nested_rows(plan),
                }
            } else {
                evaluate_in_nested_rows(*input)
            };
            SqlPlan::Subquery {
                input: Box::new(input),
                filters,
                projection: evaluated_by_tail(projection),
                window_functions,
                sort_keys,
                offset,
                distinct,
                limit,
            }
        }
        other => match split_read(other) {
            Read::Whole(plan) => plan,
            Read::Split { leaf, tail } => SqlPlan::Subquery {
                input: Box::new(leaf),
                filters: Vec::new(),
                projection: evaluated_by_tail(tail.projection),
                window_functions: tail.window_functions,
                sort_keys: tail.sort_keys,
                offset: tail.offset,
                distinct: tail.distinct,
                limit: tail.limit,
            },
        },
    }
}

/// The clauses a tail applies over the rows of its leaf.
#[derive(Default)]
struct Tail {
    projection: Vec<Projection>,
    window_functions: Vec<WindowSpec>,
    sort_keys: Vec<SortKey>,
    offset: usize,
    distinct: bool,
    limit: Option<usize>,
}

/// One read of a stored relation or a named definition.
enum Read {
    /// The plan holds no Control-Plane item, or reads no relation by scan.
    Whole(SqlPlan),
    /// The read of whole rows, and the clauses its tail applies.
    Split { leaf: SqlPlan, tail: Tail },
}

/// Take the SELECT list of a scan that holds a Control-Plane item.
///
/// The leaf keeps the filters, and keeps the sort and the row bound when
/// nothing has to run before them. A window function or DISTINCT runs before
/// the bound, so with either one the tail takes all of them.
fn split_read(plan: SqlPlan) -> Read {
    let mut leaf = plan;
    let mut tail = Tail::default();
    match &mut leaf {
        SqlPlan::Scan {
            projection,
            sort_keys,
            limit,
            offset,
            distinct,
            window_functions,
            ..
        }
        | SqlPlan::DocumentIndexLookup(DocumentIndexLookupPlan {
            projection,
            sort_keys,
            limit,
            offset,
            distinct,
            window_functions,
            ..
        }) if holds_cp_entry(projection) => {
            tail.projection = std::mem::take(projection);
            if *distinct || !window_functions.is_empty() {
                tail.window_functions = std::mem::take(window_functions);
                tail.sort_keys = std::mem::take(sort_keys);
                tail.offset = std::mem::take(offset);
                tail.distinct = std::mem::take(distinct);
                tail.limit = limit.take();
            }
        }
        SqlPlan::TimeseriesScan(TimeseriesScanPlan { projection, .. })
        | SqlPlan::RangeScan(RangeScanPlan { projection, .. })
            if holds_cp_entry(projection) =>
        {
            tail.projection = std::mem::take(projection);
        }
        _ => return Read::Whole(leaf),
    }
    Read::Split { leaf, tail }
}

pub(crate) fn holds_cp_entry(projection: &[Projection]) -> bool {
    projection
        .iter()
        .any(|p| matches!(p, Projection::CpComputed { .. }))
}

/// `projection` with each Control-Plane item as an item the tail evaluates.
fn evaluated_by_tail(projection: Vec<Projection>) -> Vec<Projection> {
    projection
        .into_iter()
        .map(|entry| match entry {
            Projection::CpComputed { expr, alias } => Projection::Computed { expr, alias },
            Projection::Computed { .. }
            | Projection::Column(_)
            | Projection::Star
            | Projection::QualifiedStar(_) => entry,
        })
        .collect()
}

#[cfg(test)]
#[path = "nested_projection_tests.rs"]
mod tests;
