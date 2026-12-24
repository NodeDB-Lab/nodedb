// SPDX-License-Identifier: Apache-2.0

//! Which functions are index-owned.

use crate::functions::registry::{FunctionRegistry, SearchTrigger};
use crate::types_expr::SqlExpr;

/// Whether the search trigger `trigger` names a function that reads an
/// index and has no per-row value.
pub(super) fn is_index_owned(trigger: SearchTrigger) -> bool {
    match trigger {
        SearchTrigger::MultiVectorSearch
        | SearchTrigger::SparseSearch
        | SearchTrigger::TextSearch
        | SearchTrigger::HybridSearch
        | SearchTrigger::TextMatch
        | SearchTrigger::GraphSearch => true,
        // The vector distances and the spatial predicates evaluate per row;
        // the time bucket is a scalar; the array functions are table-valued
        // and planned from FROM.
        SearchTrigger::None
        | SearchTrigger::VectorSearch
        | SearchTrigger::SpatialDWithin
        | SearchTrigger::SpatialDWithin3D
        | SearchTrigger::SpatialContains
        | SearchTrigger::SpatialIntersects
        | SearchTrigger::SpatialWithin
        | SearchTrigger::TimeBucket
        | SearchTrigger::ArraySlice
        | SearchTrigger::ArrayProject
        | SearchTrigger::ArrayAgg
        | SearchTrigger::ArrayElementwise
        | SearchTrigger::ArrayFlush
        | SearchTrigger::ArrayCompact => false,
    }
}

/// The first index-owned search function `expr` calls outside a subquery.
pub(super) fn first_search_function<'e>(
    expr: &'e SqlExpr,
    functions: &FunctionRegistry,
) -> Option<&'e str> {
    let find = |e: &'e SqlExpr| first_search_function(e, functions);
    match expr {
        SqlExpr::Function { name, args, .. } => {
            if is_index_owned(functions.search_trigger(name)) {
                return Some(name.as_str());
            }
            args.iter().find_map(find)
        }
        SqlExpr::BinaryOp { left, right, .. } | SqlExpr::QuantifiedCompare { left, right, .. } => {
            find(left).or_else(|| find(right))
        }
        SqlExpr::UnaryOp { expr, .. }
        | SqlExpr::Cast { expr, .. }
        | SqlExpr::IsNull { expr, .. } => find(expr),
        SqlExpr::Case {
            operand,
            when_then,
            else_expr,
        } => operand
            .as_deref()
            .and_then(find)
            .or_else(|| {
                when_then
                    .iter()
                    .find_map(|(when, then)| find(when).or_else(|| find(then)))
            })
            .or_else(|| else_expr.as_deref().and_then(find)),
        SqlExpr::InList { expr, list, .. } => find(expr).or_else(|| list.iter().find_map(find)),
        SqlExpr::Between {
            expr, low, high, ..
        } => find(expr).or_else(|| find(low)).or_else(|| find(high)),
        SqlExpr::Like { expr, pattern, .. } => find(expr).or_else(|| find(pattern)),
        SqlExpr::ArrayLiteral(items) => items.iter().find_map(find),
        SqlExpr::Column { .. } | SqlExpr::Literal(_) | SqlExpr::Subquery(_) | SqlExpr::Wildcard => {
            None
        }
    }
}
