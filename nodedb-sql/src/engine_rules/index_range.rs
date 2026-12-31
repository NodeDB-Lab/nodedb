// SPDX-License-Identifier: Apache-2.0

//! Shared range-and-ORDER-BY-to-index rewrite for the document engines.

use crate::planner::computed_tail;
use crate::types::*;
use crate::types_expr::{BinaryOp, SqlExpr, SqlValue};

use super::params::ScanParams;

/// Normalize a strict column name or JSON path to the canonical `$.field` form
/// stored in the catalog.
fn canonical_field(field: &str) -> String {
    if field.starts_with("$.") || field.starts_with('$') {
        field.to_string()
    } else {
        format!("$.{field}")
    }
}

/// Extracted bound on one indexed field from a single filter conjunct.
enum RangeBound {
    Lower { value: SqlValue, inclusive: bool },
    Upper { value: SqlValue, inclusive: bool },
    Between { low: SqlValue, high: SqlValue },
}

fn is_range_indexable_value(v: &SqlValue) -> bool {
    match v {
        SqlValue::Bool(_) | SqlValue::Int(_) | SqlValue::String(_) => true,
        SqlValue::Float(f) => !f.is_nan(),
        _ => false,
    }
}

fn extract_bound(expr: &FilterExpr) -> Option<(String, RangeBound)> {
    match expr {
        FilterExpr::Comparison { field, op, value } if is_range_indexable_value(value) => {
            let bound = match op {
                CompareOp::Gt => RangeBound::Lower {
                    value: value.clone(),
                    inclusive: false,
                },
                CompareOp::Ge => RangeBound::Lower {
                    value: value.clone(),
                    inclusive: true,
                },
                CompareOp::Lt => RangeBound::Upper {
                    value: value.clone(),
                    inclusive: false,
                },
                CompareOp::Le => RangeBound::Upper {
                    value: value.clone(),
                    inclusive: true,
                },
                CompareOp::Eq | CompareOp::Ne => return None,
            };
            Some((canonical_field(field), bound))
        }
        FilterExpr::Between { field, low, high }
            if is_range_indexable_value(low) && is_range_indexable_value(high) =>
        {
            Some((
                canonical_field(field),
                RangeBound::Between {
                    low: low.clone(),
                    high: high.clone(),
                },
            ))
        }
        FilterExpr::Expr(SqlExpr::BinaryOp { left, op, right }) => {
            let (col, val, effective_op) = match (left.as_ref(), right.as_ref()) {
                (SqlExpr::Column { name, .. }, SqlExpr::Literal(v)) => (name, v, *op),
                (SqlExpr::Literal(v), SqlExpr::Column { name, .. }) => (
                    name,
                    v,
                    match op {
                        BinaryOp::Gt => BinaryOp::Lt,
                        BinaryOp::Ge => BinaryOp::Le,
                        BinaryOp::Lt => BinaryOp::Gt,
                        BinaryOp::Le => BinaryOp::Ge,
                        _ => return None,
                    },
                ),
                _ => return None,
            };
            if !is_range_indexable_value(val) {
                return None;
            }
            let bound = match effective_op {
                BinaryOp::Gt => RangeBound::Lower {
                    value: val.clone(),
                    inclusive: false,
                },
                BinaryOp::Ge => RangeBound::Lower {
                    value: val.clone(),
                    inclusive: true,
                },
                BinaryOp::Lt => RangeBound::Upper {
                    value: val.clone(),
                    inclusive: false,
                },
                BinaryOp::Le => RangeBound::Upper {
                    value: val.clone(),
                    inclusive: true,
                },
                _ => return None,
            };
            Some((canonical_field(col), bound))
        }
        _ => None,
    }
}

/// Attempt to rewrite `ScanParams` into [`SqlPlan::RangeScan`] when a `Ready`,
/// non-partial, non-case-folded secondary index satisfies:
/// 1. Range predicates (`<`, `<=`, `>`, `>=`, `BETWEEN`) on that field, and/or
/// 2. `ORDER BY field [ASC|DESC] LIMIT k` with index-compatible `NULLS` order.
pub(crate) fn try_document_index_range(params: &ScanParams, engine: EngineType) -> Option<SqlPlan> {
    if !params.window_functions.is_empty() || params.distinct {
        return None;
    }
    if computed_tail::needs_computed_tail(&params.projection) {
        return None;
    }
    // The versioned index answers current state and pinned ordinals only.
    // `AsOf(ms)` is a wall-clock timestamp, not a `sys_from` ordinal.
    if !matches!(params.temporal.valid_time, crate::temporal::ValidTime::Any)
        || matches!(
            params.temporal.system_time,
            nodedb_types::SystemTimeScope::AllVersions | nodedb_types::SystemTimeScope::AsOf(_)
        )
    {
        return None;
    }

    // Check whether a single-column ORDER BY matches a plain Ready index.
    let order_candidate: Option<(String, bool)> = match params.sort_keys.as_slice() {
        [key] => {
            let SqlExpr::Column { name: col, .. } = &key.expr else {
                return None;
            };
            // NULL rows are absent from the secondary index. An ORDER BY that
            // asks for NULLs first on ASC or NULLs last on DESC cannot be
            // served directly by the index without a fallback scan.
            if (key.ascending && key.nulls_first) || (!key.ascending && !key.nulls_first) {
                return None;
            }
            Some((canonical_field(col), key.ascending))
        }
        [] => None,
        // Multi-column ORDER BY cannot be satisfied by a single-column index.
        _ => return None,
    };

    let plain_ready = |field: &str| {
        params.indexes.iter().find(|i| {
            i.state == IndexState::Ready
                && i.field == field
                && !i.case_insensitive
                && i.predicate.is_none()
                && !i.field.contains("[]")
        })
    };

    // Pick the target index field: ORDER BY column takes priority when present,
    // otherwise the first indexed field with a range bound in `filters`.
    let (chosen_field, ascending, order_satisfied) = if let Some((col, asc)) = order_candidate {
        let idx = plain_ready(&col)?;
        (idx.field.clone(), asc, true)
    } else {
        let first_range = params
            .filters
            .iter()
            .filter_map(|f| extract_bound(&f.expr))
            .find(|(field, _)| plain_ready(field).is_some())?;
        (first_range.0, true, false)
    };

    // Collect single-field bounds on `chosen_field` and leave all other
    // conjuncts as residual filters.
    let mut lower: Option<(SqlValue, bool)> = None;
    let mut upper: Option<(SqlValue, bool)> = None;
    let mut remaining = Vec::with_capacity(params.filters.len());
    let mut consumed_any = false;
    let mut non_null_guard = false;

    for f in &params.filters {
        let is_not_null_match = match &f.expr {
            FilterExpr::IsNotNull { field } => canonical_field(field) == chosen_field,
            FilterExpr::Expr(SqlExpr::IsNull {
                expr,
                negated: true,
            }) => matches!(
                expr.as_ref(),
                SqlExpr::Column { name, .. } if canonical_field(name) == chosen_field
            ),
            _ => false,
        };
        if is_not_null_match {
            non_null_guard = true;
            continue;
        }
        if let Some((field, bound)) = extract_bound(&f.expr)
            && field == chosen_field
        {
            match bound {
                RangeBound::Lower { value, inclusive } if lower.is_none() => {
                    lower = Some((value, inclusive));
                    consumed_any = true;
                    continue;
                }
                RangeBound::Upper { value, inclusive } if upper.is_none() => {
                    upper = Some((value, inclusive));
                    consumed_any = true;
                    continue;
                }
                RangeBound::Between { low, high } if lower.is_none() && upper.is_none() => {
                    lower = Some((low, true));
                    upper = Some((high, true));
                    consumed_any = true;
                    continue;
                }
                _ => {}
            }
        }
        remaining.push(f.clone());
    }

    // Require either a range bound OR an ORDER BY + LIMIT guarded by `IS NOT NULL`
    // so nullable columns never silently drop NULL rows.
    if !consumed_any && !(order_satisfied && params.limit.is_some() && non_null_guard) {
        return None;
    }

    let (lower_val, lower_inc) = match lower {
        Some((v, inc)) => (Some(v), inc),
        None => (None, true),
    };
    let (upper_val, upper_inc) = match upper {
        Some((v, inc)) => (Some(v), inc),
        None => (None, false),
    };

    Some(SqlPlan::RangeScan(RangeScanPlan {
        collection: params.collection.clone(),
        alias: params.alias.clone(),
        engine,
        field: chosen_field,
        lower: lower_val,
        lower_inclusive: lower_inc,
        upper: upper_val,
        upper_inclusive: upper_inc,
        ascending,
        filters: remaining,
        sort_keys: if order_satisfied {
            Vec::new()
        } else {
            params.sort_keys.clone()
        },
        // The query tail skips OFFSET, so the scan reads through it.
        limit: params
            .limit
            .map(|limit| limit.saturating_add(params.offset)),
        offset: 0,
        case_insensitive: false,
        temporal: params.temporal,
        projection: computed_tail::body_projection(&params.projection),
    }))
}
