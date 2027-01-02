// SPDX-License-Identifier: Apache-2.0

//! Multi-key equality extraction for document index lookups (`#797`).
//!
//! Recognizes:
//! - `FilterExpr::InList { field, values }`
//! - `SqlExpr::InList { expr: Column, list: [Literal...], negated: false }`
//! - Same-column `OR` equality chains (`k = v1 OR k = v2 ...`)
//!
//! Normalizes values by stripping SQL `NULL`s (which never match `=`/`IN`),
//! deduplicating while preserving first-seen order, and collapsing a
//! single non-NULL value to a plain equality lookup.

use crate::types::{BinaryOp, FilterExpr, SqlExpr, SqlValue};

/// A normalized multi-key equality extracted from one filter expression.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct MultiKeyEquality {
    pub field: String,
    /// Non-NULL, deduplicated values in first-seen order.
    /// Empty when every member was `NULL` (or the input list was empty).
    pub values: Vec<SqlValue>,
}

/// Extract a multi-key equality from `filter`, if it represents an
/// un-negated `IN` list or same-column `OR` chain of equalities against
/// literals.
pub(crate) fn extract_multi_key_equality(filter: &FilterExpr) -> Option<MultiKeyEquality> {
    match filter {
        FilterExpr::InList { field, values } => Some(MultiKeyEquality {
            field: field.clone(),
            values: dedup_non_null(values),
        }),
        FilterExpr::Expr(expr) => extract_from_expr(expr),
        _ => None,
    }
}

/// Extract a multi-key equality from a `SqlExpr`.
pub(crate) fn extract_from_expr(expr: &SqlExpr) -> Option<MultiKeyEquality> {
    match expr {
        SqlExpr::InList {
            expr: inner,
            list,
            negated: false,
        } => {
            let SqlExpr::Column { name, .. } = inner.as_ref() else {
                return None;
            };
            let mut raw = Vec::with_capacity(list.len());
            for item in list {
                let SqlExpr::Literal(val) = item else {
                    return None;
                };
                raw.push(val.clone());
            }
            Some(MultiKeyEquality {
                field: name.clone(),
                values: dedup_non_null(&raw),
            })
        }
        SqlExpr::QuantifiedCompare {
            left,
            op: BinaryOp::Eq,
            all: false,
            right,
        } => {
            let SqlExpr::Column { name, .. } = left.as_ref() else {
                return None;
            };
            let raw = extract_array_literals(right)?;
            Some(MultiKeyEquality {
                field: name.clone(),
                values: dedup_non_null(&raw),
            })
        }
        SqlExpr::BinaryOp {
            op: BinaryOp::Or, ..
        } => {
            let mut field: Option<String> = None;
            let mut raw = Vec::new();
            if collect_or_equalities(expr, &mut field, &mut raw) {
                Some(MultiKeyEquality {
                    field: field?,
                    values: dedup_non_null(&raw),
                })
            } else {
                None
            }
        }
        _ => None,
    }
}

fn collect_or_equalities(
    expr: &SqlExpr,
    field: &mut Option<String>,
    out: &mut Vec<SqlValue>,
) -> bool {
    match expr {
        SqlExpr::BinaryOp {
            left,
            op: BinaryOp::Or,
            right,
        } => collect_or_equalities(left, field, out) && collect_or_equalities(right, field, out),
        SqlExpr::BinaryOp {
            left,
            op: BinaryOp::Eq,
            right,
        } => {
            let (col, lit) = match (left.as_ref(), right.as_ref()) {
                (SqlExpr::Column { name, .. }, SqlExpr::Literal(v))
                | (SqlExpr::Literal(v), SqlExpr::Column { name, .. }) => (name, v),
                _ => return false,
            };
            match field.as_deref() {
                None => *field = Some(col.clone()),
                Some(existing) if existing == col => {}
                Some(_) => return false,
            }
            out.push(lit.clone());
            true
        }
        SqlExpr::InList {
            expr: inner,
            list,
            negated: false,
        } => {
            let SqlExpr::Column { name, .. } = inner.as_ref() else {
                return false;
            };
            match field.as_deref() {
                None => *field = Some(name.clone()),
                Some(existing) if existing == name => {}
                Some(_) => return false,
            }
            for item in list {
                let SqlExpr::Literal(v) = item else {
                    return false;
                };
                out.push(v.clone());
            }
            true
        }
        SqlExpr::QuantifiedCompare {
            left,
            op: BinaryOp::Eq,
            all: false,
            right,
        } => {
            let SqlExpr::Column { name, .. } = left.as_ref() else {
                return false;
            };
            let Some(items) = extract_array_literals(right) else {
                return false;
            };
            match field.as_deref() {
                None => *field = Some(name.clone()),
                Some(existing) if existing == name => {}
                Some(_) => return false,
            }
            out.extend(items);
            true
        }
        _ => false,
    }
}

fn extract_array_literals(expr: &SqlExpr) -> Option<Vec<SqlValue>> {
    match expr {
        SqlExpr::ArrayLiteral(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                let SqlExpr::Literal(v) = item else {
                    return None;
                };
                out.push(v.clone());
            }
            Some(out)
        }
        SqlExpr::Literal(SqlValue::Array(items)) => Some(items.clone()),
        _ => None,
    }
}

/// Remove `SqlValue::Null` entries and deduplicate remaining literals while
/// preserving first-seen order.
fn dedup_non_null(values: &[SqlValue]) -> Vec<SqlValue> {
    let mut out = Vec::with_capacity(values.len());
    for value in values {
        if matches!(value, SqlValue::Null) {
            continue;
        }
        if !out.iter().any(|existing| existing == value) {
            out.push(value.clone());
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(name: &str) -> Box<SqlExpr> {
        Box::new(SqlExpr::Column {
            table: None,
            name: name.into(),
        })
    }

    fn lit_int(n: i64) -> SqlExpr {
        SqlExpr::Literal(SqlValue::Int(n))
    }

    #[test]
    fn in_list_strips_nulls_and_dedups() {
        let filter = FilterExpr::InList {
            field: "k".into(),
            values: vec![
                SqlValue::Int(1),
                SqlValue::Null,
                SqlValue::Int(2),
                SqlValue::Int(1),
            ],
        };
        let got = extract_multi_key_equality(&filter).expect("multi-key");
        assert_eq!(got.field, "k");
        assert_eq!(got.values, vec![SqlValue::Int(1), SqlValue::Int(2)]);
    }

    #[test]
    fn or_chain_same_column_extracts_and_mixed_column_declines() {
        let same = SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::BinaryOp {
                left: col("k"),
                op: BinaryOp::Eq,
                right: Box::new(lit_int(1)),
            }),
            op: BinaryOp::Or,
            right: Box::new(SqlExpr::BinaryOp {
                left: col("k"),
                op: BinaryOp::Eq,
                right: Box::new(lit_int(2)),
            }),
        };
        let got = extract_from_expr(&same).expect("same-col OR");
        assert_eq!(got.field, "k");
        assert_eq!(got.values, vec![SqlValue::Int(1), SqlValue::Int(2)]);

        let mixed = SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::BinaryOp {
                left: col("k"),
                op: BinaryOp::Eq,
                right: Box::new(lit_int(1)),
            }),
            op: BinaryOp::Or,
            right: Box::new(SqlExpr::BinaryOp {
                left: col("other"),
                op: BinaryOp::Eq,
                right: Box::new(lit_int(2)),
            }),
        };
        assert!(extract_from_expr(&mixed).is_none());
    }

    #[test]
    fn negated_in_list_declines() {
        let negated = SqlExpr::InList {
            expr: col("k"),
            list: vec![lit_int(1), lit_int(2)],
            negated: true,
        };
        assert!(extract_from_expr(&negated).is_none());
    }

    #[test]
    fn eq_any_array_extracts_strips_nulls_and_handles_empty() {
        let any_arr = SqlExpr::QuantifiedCompare {
            left: col("k"),
            op: BinaryOp::Eq,
            all: false,
            right: Box::new(SqlExpr::ArrayLiteral(vec![
                lit_int(1),
                SqlExpr::Literal(SqlValue::Null),
                lit_int(2),
                lit_int(1),
            ])),
        };
        let got = extract_from_expr(&any_arr).expect("= ANY array");
        assert_eq!(got.field, "k");
        assert_eq!(got.values, vec![SqlValue::Int(1), SqlValue::Int(2)]);

        let empty_any = SqlExpr::QuantifiedCompare {
            left: col("k"),
            op: BinaryOp::Eq,
            all: false,
            right: Box::new(SqlExpr::Literal(SqlValue::Array(Vec::new()))),
        };
        let got = extract_from_expr(&empty_any).expect("= ANY empty array");
        assert!(got.values.is_empty());

        let all_arr = SqlExpr::QuantifiedCompare {
            left: col("k"),
            op: BinaryOp::Eq,
            all: true,
            right: Box::new(SqlExpr::ArrayLiteral(vec![lit_int(1)])),
        };
        assert!(extract_from_expr(&all_arr).is_none());
    }
}
