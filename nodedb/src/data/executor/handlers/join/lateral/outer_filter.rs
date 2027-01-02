// SPDX-License-Identifier: BUSL-1.1

//! The inner filters of a LATERAL loop, bound to one outer row.
//!
//! The planner names each outer column under the marked outer qualifier, and
//! every other column is an inner column. Binding replaces each outer column
//! with the outer row's value, so the inner scan reads inner fields only:
//!
//! - A column comparison with one outer side becomes a literal comparison of
//!   the inner column.
//! - A comparison that reads only the outer row becomes a constant.
//! - An expression filter reads each outer column as a literal.
//! - An inner column drops its qualifier, as the inner rows key it bare.
//!
//! An outer value that is NULL or missing makes a comparison unknown, so the
//! filter keeps no row.

use nodedb_query::Truth;
use nodedb_query::expr::SqlExpr;
use nodedb_types::Value;

use super::inner_order::bind_outer_columns;
use super::shared::{OuterRow, correlation_value, extract_outer_field, outer_field};
use crate::bridge::scan_filter::{FilterOp, ScanFilter};

/// `filters` with every outer column bound to `outer`'s value.
pub(super) fn bind_outer_values(
    filters: Vec<ScanFilter>,
    outer: &OuterRow,
    outer_alias: &str,
) -> crate::Result<Vec<ScanFilter>> {
    filters
        .into_iter()
        .map(|filter| bind_filter(filter, outer, outer_alias))
        .collect()
}

fn bind_filter(f: ScanFilter, outer: &OuterRow, outer_alias: &str) -> crate::Result<ScanFilter> {
    if !f.clauses.is_empty() {
        let clauses = f
            .clauses
            .into_iter()
            .map(|clause| bind_outer_values(clause, outer, outer_alias))
            .collect::<crate::Result<Vec<_>>>()?;
        return Ok(ScanFilter {
            field: inner_field(&f.field).to_string(),
            clauses,
            ..f
        });
    }
    if matches!(f.op, FilterOp::Expr) {
        let expr = f
            .expr
            .as_ref()
            .map(|expr| bind_outer_columns(expr, outer, outer_alias, inner_field))
            .transpose()?;
        return Ok(ScanFilter { expr, ..f });
    }
    match column_comparison(f.op) {
        Some(literal) => bind_column_comparison(f, literal, outer, outer_alias),
        None => match outer_field(&f.field, outer_alias) {
            // The filter reads only the outer row.
            Some(field) => {
                let value = extract_outer_field(outer, field)?.unwrap_or(Value::Null);
                let probe = ScanFilter {
                    field: PROBE_FIELD.to_string(),
                    ..f
                };
                Ok(constant(
                    probe.eval_truth(&probe_row(value), &builtin_crs())?,
                ))
            }
            None => Ok(ScanFilter {
                field: inner_field(&f.field).to_string(),
                ..f
            }),
        },
    }
}

/// Bind a column comparison `field <op> value-column`. `literal` is the
/// literal op of the same comparison.
fn bind_column_comparison(
    f: ScanFilter,
    literal: FilterOp,
    outer: &OuterRow,
    outer_alias: &str,
) -> crate::Result<ScanFilter> {
    let Value::String(column) = &f.value else {
        return Ok(f);
    };
    let left = outer_field(&f.field, outer_alias);
    let right = outer_field(column, outer_alias);
    let outer_value = |field: &str| correlation_value(outer, field);
    match (left, right) {
        (None, None) => Ok(ScanFilter {
            field: inner_field(&f.field).to_string(),
            value: Value::String(inner_field(column).to_string()),
            ..f
        }),
        (None, Some(right)) => match outer_value(right)? {
            Some(value) => Ok(literal_filter(inner_field(&f.field), literal, value)),
            None => Ok(constant(Truth::Unknown)),
        },
        (Some(left), None) => match outer_value(left)? {
            Some(value) => Ok(literal_filter(inner_field(column), flipped(literal), value)),
            None => Ok(constant(Truth::Unknown)),
        },
        (Some(left), Some(right)) => match (outer_value(left)?, outer_value(right)?) {
            (Some(left), Some(right)) => {
                let probe = literal_filter(PROBE_FIELD, literal, right);
                Ok(constant(
                    probe.eval_truth(&probe_row(left), &builtin_crs())?,
                ))
            }
            _ => Ok(constant(Truth::Unknown)),
        },
    }
}

/// The key a constant comparison reads its outer value under.
const PROBE_FIELD: &str = "value";

/// A one-field row holding `value` under [`PROBE_FIELD`].
fn probe_row(value: Value) -> Value {
    Value::Object([(PROBE_FIELD.to_string(), value)].into_iter().collect())
}

/// The CRS context of a comparison of two values, which reads no geometry.
fn builtin_crs() -> nodedb_crs::CrsContext<'static> {
    nodedb_crs::CrsContext::builtin_only()
}

/// A filter that is `truth` for every inner row. An unknown one keeps no row,
/// and its negation keeps none either.
fn constant(truth: Truth) -> ScanFilter {
    let value = match truth {
        Truth::True => {
            return ScanFilter {
                field: String::new(),
                op: FilterOp::MatchAll,
                value: Value::Null,
                clauses: Vec::new(),
                expr: None,
            };
        }
        Truth::False => Value::Bool(false),
        Truth::Unknown => Value::Null,
    };
    ScanFilter {
        field: String::new(),
        op: FilterOp::Expr,
        value: Value::Null,
        clauses: Vec::new(),
        expr: Some(SqlExpr::Literal(value)),
    }
}

fn literal_filter(field: &str, op: FilterOp, value: Value) -> ScanFilter {
    ScanFilter {
        field: field.to_string(),
        op,
        value,
        clauses: Vec::new(),
        expr: None,
    }
}

/// The literal op of a column comparison. `None` for any other op.
pub(super) fn column_comparison(op: FilterOp) -> Option<FilterOp> {
    Some(match op {
        FilterOp::EqColumn => FilterOp::Eq,
        FilterOp::NeColumn => FilterOp::Ne,
        FilterOp::GtColumn => FilterOp::Gt,
        FilterOp::GteColumn => FilterOp::Gte,
        FilterOp::LtColumn => FilterOp::Lt,
        FilterOp::LteColumn => FilterOp::Lte,
        _ => return None,
    })
}

/// The op of the same comparison with its operands swapped.
fn flipped(op: FilterOp) -> FilterOp {
    match op {
        FilterOp::Gt => FilterOp::Lt,
        FilterOp::Gte => FilterOp::Lte,
        FilterOp::Lt => FilterOp::Gt,
        FilterOp::Lte => FilterOp::Gte,
        other => other,
    }
}

/// An inner field without its relation qualifier.
pub(super) fn inner_field(field: &str) -> &str {
    field.split_once('.').map_or(field, |(_, column)| column)
}

#[cfg(test)]
#[path = "outer_filter_tests.rs"]
mod tests;
