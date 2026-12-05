// SPDX-License-Identifier: BUSL-1.1

//! Raw WHERE `SqlExpr` → `ScanFilter` list.
//!
//! Filter expressions the planner can reduce to simple `(field, op, value)`
//! triples travel as native `ScanFilter` records; any expression the planner
//! cannot reduce — scalar functions in WHERE, non-literal BETWEEN bounds,
//! column arithmetic, `NOT(...)`, IN with computed elements — is shipped
//! verbatim as a `FilterOp::Expr` carrying a `nodedb_query::expr::SqlExpr`.
//! The Data Plane evaluates that against each candidate row via the shared
//! evaluator.

use nodedb_sql::planner::qualified_name;
use nodedb_sql::types::{SqlExpr, SqlValue};

use crate::control::planner::sql_plan_convert::expr::{
    sql_expr_to_bridge_expr, sql_expr_to_bridge_expr_qualified,
};
use crate::control::planner::sql_plan_convert::value::sql_value_to_nodedb_value;

/// Build a `ScanFilter` carrying a full expression predicate. Used whenever
/// the planner cannot reduce the WHERE expression to a simple
/// `(field, op, value)` tuple.
pub(crate) fn expr_filter(expr: &SqlExpr) -> nodedb_query::scan_filter::ScanFilter {
    nodedb_query::scan_filter::ScanFilter {
        field: String::new(),
        op: nodedb_query::scan_filter::FilterOp::Expr,
        value: nodedb_types::Value::Null,
        clauses: Vec::new(),
        expr: Some(sql_expr_to_bridge_expr(expr)),
    }
}

/// Like [`expr_filter`] but qualifies column references with table names
/// for evaluation against join-merged documents.
pub(crate) fn expr_filter_qualified(expr: &SqlExpr) -> nodedb_query::scan_filter::ScanFilter {
    nodedb_query::scan_filter::ScanFilter {
        field: String::new(),
        op: nodedb_query::scan_filter::FilterOp::Expr,
        value: nodedb_types::Value::Null,
        clauses: Vec::new(),
        expr: Some(sql_expr_to_bridge_expr_qualified(expr)),
    }
}

/// Convert a raw `SqlExpr` (from WHERE clause) to a `ScanFilter` list.
///
/// Tries to produce simple, field-indexed filters for common cases (direct
/// comparisons, BETWEEN with literals, IN with literals) so the scanner can
/// use its fast pre-filtered path. Anything that doesn't fit — scalar
/// functions on the LHS, arithmetic, NOT, non-literal bounds — is shipped
/// as a single `FilterOp::Expr` carrying the whole expression tree.
pub(super) fn sql_expr_to_join_scan_filters(
    root: &SqlExpr,
) -> Vec<nodedb_query::scan_filter::ScanFilter> {
    use nodedb_query::scan_filter::{FilterOp, ScanFilter};

    match root {
        SqlExpr::BinaryOp {
            left,
            op: nodedb_sql::types::BinaryOp::And,
            right,
        } => {
            let mut filters = sql_expr_to_join_scan_filters(left);
            filters.extend(sql_expr_to_join_scan_filters(right));
            filters
        }
        SqlExpr::BinaryOp {
            left,
            op: nodedb_sql::types::BinaryOp::Or,
            right,
        } => vec![ScanFilter {
            field: String::new(),
            op: FilterOp::Or,
            value: nodedb_types::Value::Null,
            clauses: vec![
                sql_expr_to_join_scan_filters(left),
                sql_expr_to_join_scan_filters(right),
            ],
            expr: None,
        }],
        SqlExpr::UnaryOp {
            op: nodedb_sql::types::UnaryOp::Not,
            expr,
        } => vec![ScanFilter {
            field: String::new(),
            op: FilterOp::Not,
            value: nodedb_types::Value::Null,
            clauses: vec![sql_expr_to_join_scan_filters(expr)],
            expr: None,
        }],
        _ => {
            let filters = sql_expr_to_scan_filters(root);
            if filters.len() == 1 && filters[0].op == FilterOp::Expr {
                vec![expr_filter_qualified(root)]
            } else {
                filters
            }
        }
    }
}

pub(super) fn sql_expr_to_scan_filters(
    root: &SqlExpr,
) -> Vec<nodedb_query::scan_filter::ScanFilter> {
    use nodedb_query::scan_filter::{FilterOp, ScanFilter};

    match root {
        SqlExpr::BinaryOp {
            left,
            op: nodedb_sql::types::BinaryOp::And,
            right,
        } => {
            let mut filters = sql_expr_to_scan_filters(left);
            filters.extend(sql_expr_to_scan_filters(right));
            filters
        }
        SqlExpr::BinaryOp {
            left,
            op: nodedb_sql::types::BinaryOp::Or,
            right,
        } => {
            let left_filters = sql_expr_to_scan_filters(left);
            let right_filters = sql_expr_to_scan_filters(right);
            vec![ScanFilter {
                field: String::new(),
                op: FilterOp::Or,
                value: nodedb_types::Value::Null,
                clauses: vec![left_filters, right_filters],
                expr: None,
            }]
        }
        SqlExpr::UnaryOp {
            op: nodedb_sql::types::UnaryOp::Not,
            expr,
        } => vec![ScanFilter {
            field: String::new(),
            op: FilterOp::Not,
            value: nodedb_types::Value::Null,
            clauses: vec![sql_expr_to_scan_filters(expr)],
            expr: None,
        }],
        SqlExpr::BinaryOp { left, op, right } => {
            let field = match left.as_ref() {
                SqlExpr::Column { table, name } => qualified_name(table.as_deref(), name),
                SqlExpr::Function { name, args, .. } => {
                    // HAVING fast path: COUNT(*) > 2 → field = "count(*)".
                    // Any other function goes through the generic evaluator.
                    if !is_aggregate_function(name) {
                        return vec![expr_filter(root)];
                    }
                    let arg = args
                        .first()
                        .map(|a| match a {
                            SqlExpr::Column { table, name } => {
                                qualified_name(table.as_deref(), name)
                            }
                            SqlExpr::Literal(nodedb_sql::types::SqlValue::String(s)) => s.clone(),
                            _ => "*".to_string(),
                        })
                        .unwrap_or_else(|| "*".to_string());
                    nodedb_query::agg_key::canonical_agg_key(name, &arg)
                }
                _ => return vec![expr_filter(root)],
            };
            let value = match right.as_ref() {
                SqlExpr::Literal(v) => sql_value_to_nodedb_value(v),
                SqlExpr::Column { table, name } => {
                    let col_op = match op {
                        nodedb_sql::types::BinaryOp::Gt => FilterOp::GtColumn,
                        nodedb_sql::types::BinaryOp::Ge => FilterOp::GteColumn,
                        nodedb_sql::types::BinaryOp::Lt => FilterOp::LtColumn,
                        nodedb_sql::types::BinaryOp::Le => FilterOp::LteColumn,
                        nodedb_sql::types::BinaryOp::Eq => FilterOp::EqColumn,
                        nodedb_sql::types::BinaryOp::Ne => FilterOp::NeColumn,
                        _ => return vec![expr_filter(root)],
                    };
                    return vec![ScanFilter {
                        field,
                        op: col_op,
                        value: nodedb_types::Value::String(qualified_name(table.as_deref(), name)),
                        clauses: Vec::new(),
                        expr: None,
                    }];
                }
                _ => return vec![expr_filter(root)],
            };
            let filter_op = match op {
                nodedb_sql::types::BinaryOp::Eq => FilterOp::Eq,
                nodedb_sql::types::BinaryOp::Ne => FilterOp::Ne,
                nodedb_sql::types::BinaryOp::Gt => FilterOp::Gt,
                nodedb_sql::types::BinaryOp::Ge => FilterOp::Gte,
                nodedb_sql::types::BinaryOp::Lt => FilterOp::Lt,
                nodedb_sql::types::BinaryOp::Le => FilterOp::Lte,
                _ => return vec![expr_filter(root)],
            };
            vec![ScanFilter {
                field,
                op: filter_op,
                value,
                clauses: Vec::new(),
                expr: None,
            }]
        }
        SqlExpr::IsNull { expr, negated } => {
            let field = match expr.as_ref() {
                SqlExpr::Column { table, name } => qualified_name(table.as_deref(), name),
                _ => return vec![expr_filter(root)],
            };
            let op = if *negated {
                FilterOp::IsNotNull
            } else {
                FilterOp::IsNull
            };
            vec![ScanFilter {
                field,
                op,
                value: nodedb_types::Value::Null,
                clauses: Vec::new(),
                expr: None,
            }]
        }
        SqlExpr::InList {
            expr,
            list,
            negated,
        } => {
            let field = match expr.as_ref() {
                SqlExpr::Column { table, name } => qualified_name(table.as_deref(), name),
                _ => return vec![expr_filter(root)],
            };
            // If any list element is non-literal, the IN set cannot be
            // pre-materialized — fall back to expression evaluation so the
            // computed values are honoured per row.
            if list.iter().any(|e| !matches!(e, SqlExpr::Literal(_))) {
                return vec![expr_filter(root)];
            }
            let values: Vec<nodedb_types::Value> = list
                .iter()
                .filter_map(|e| match e {
                    SqlExpr::Literal(v) => Some(sql_value_to_nodedb_value(v)),
                    _ => None,
                })
                .collect();
            vec![ScanFilter {
                field,
                op: if *negated {
                    FilterOp::NotIn
                } else {
                    FilterOp::In
                },
                value: nodedb_types::Value::Array(values),
                clauses: Vec::new(),
                expr: None,
            }]
        }
        SqlExpr::QuantifiedCompare {
            left,
            op: nodedb_sql::types::BinaryOp::Eq,
            all: false,
            right,
        } => {
            let SqlExpr::Column { table, name } = left.as_ref() else {
                return vec![expr_filter(root)];
            };
            let SqlExpr::ArrayLiteral(list) = right.as_ref() else {
                return vec![expr_filter(root)];
            };
            let Some(values) = list
                .iter()
                .map(|elem| match elem {
                    SqlExpr::Literal(v) if !matches!(v, SqlValue::Array(_)) => {
                        Some(sql_value_to_nodedb_value(v))
                    }
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()
            else {
                return vec![expr_filter(root)];
            };
            vec![ScanFilter {
                field: qualified_name(table.as_deref(), name),
                op: FilterOp::In,
                value: nodedb_types::Value::Array(values),
                clauses: Vec::new(),
                expr: None,
            }]
        }
        SqlExpr::Like {
            expr,
            pattern,
            negated,
            case_insensitive,
        } => {
            let field = match expr.as_ref() {
                SqlExpr::Column { table, name } => qualified_name(table.as_deref(), name),
                _ => return vec![expr_filter(root)],
            };
            let pat = match pattern.as_ref() {
                SqlExpr::Literal(SqlValue::String(s)) => s.clone(),
                _ => return vec![expr_filter(root)],
            };
            let op = match (*case_insensitive, *negated) {
                (false, false) => FilterOp::Like,
                (false, true) => FilterOp::NotLike,
                (true, false) => FilterOp::Ilike,
                (true, true) => FilterOp::NotIlike,
            };
            vec![ScanFilter {
                field,
                op,
                value: nodedb_types::Value::String(pat),
                clauses: Vec::new(),
                expr: None,
            }]
        }
        SqlExpr::Between {
            expr,
            low,
            high,
            negated,
        } => {
            let field = match expr.as_ref() {
                SqlExpr::Column { table, name } => qualified_name(table.as_deref(), name),
                _ => return vec![expr_filter(root)],
            };
            let low_val = match low.as_ref() {
                SqlExpr::Literal(v) => sql_value_to_nodedb_value(v),
                _ => return vec![expr_filter(root)],
            };
            let high_val = match high.as_ref() {
                SqlExpr::Literal(v) => sql_value_to_nodedb_value(v),
                _ => return vec![expr_filter(root)],
            };
            if *negated {
                // NOT BETWEEN → lt OR gt (outside the range)
                vec![ScanFilter {
                    field: String::new(),
                    op: FilterOp::Or,
                    value: nodedb_types::Value::Null,
                    clauses: vec![
                        vec![ScanFilter {
                            field: field.clone(),
                            op: FilterOp::Lt,
                            value: low_val,
                            clauses: Vec::new(),
                            expr: None,
                        }],
                        vec![ScanFilter {
                            field,
                            op: FilterOp::Gt,
                            value: high_val,
                            clauses: Vec::new(),
                            expr: None,
                        }],
                    ],
                    expr: None,
                }]
            } else {
                // BETWEEN → gte AND lte
                vec![
                    ScanFilter {
                        field: field.clone(),
                        op: FilterOp::Gte,
                        value: low_val,
                        clauses: Vec::new(),
                        expr: None,
                    },
                    ScanFilter {
                        field,
                        op: FilterOp::Lte,
                        value: high_val,
                        clauses: Vec::new(),
                        expr: None,
                    },
                ]
            }
        }
        _ => vec![expr_filter(root)],
    }
}

/// Aggregate function names — these are the only functions whose reduction
/// through the HAVING fast path is sound. Anything else on the LHS of a
/// comparison must go through the generic expression evaluator.
fn is_aggregate_function(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "count" | "sum" | "avg" | "min" | "max"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_query::scan_filter::FilterOp;
    use nodedb_sql::types::{SqlExpr, SqlValue};

    fn like_expr(case_insensitive: bool, negated: bool) -> SqlExpr {
        SqlExpr::Like {
            expr: Box::new(SqlExpr::Column {
                table: None,
                name: "name".into(),
            }),
            pattern: Box::new(SqlExpr::Literal(SqlValue::String("foo%".into()))),
            negated,
            case_insensitive,
        }
    }

    #[test]
    fn like_emits_like_op() {
        let filters = sql_expr_to_scan_filters(&like_expr(false, false));
        assert_eq!(filters.len(), 1);
        assert_eq!(filters[0].op, FilterOp::Like);
    }

    #[test]
    fn not_like_emits_not_like_op() {
        let filters = sql_expr_to_scan_filters(&like_expr(false, true));
        assert_eq!(filters.len(), 1);
        assert_eq!(filters[0].op, FilterOp::NotLike);
    }

    #[test]
    fn ilike_emits_ilike_op() {
        let filters = sql_expr_to_scan_filters(&like_expr(true, false));
        assert_eq!(filters.len(), 1);
        assert_eq!(filters[0].op, FilterOp::Ilike);
    }

    #[test]
    fn not_ilike_emits_not_ilike_op() {
        let filters = sql_expr_to_scan_filters(&like_expr(true, true));
        assert_eq!(filters.len(), 1);
        assert_eq!(filters[0].op, FilterOp::NotIlike);
    }

    #[test]
    fn quantified_eq_any_literal_array_lowers_to_in_while_all_stays_expr() {
        let any_eq = SqlExpr::QuantifiedCompare {
            left: Box::new(SqlExpr::Column {
                table: None,
                name: "id".into(),
            }),
            op: nodedb_sql::types::BinaryOp::Eq,
            all: false,
            right: Box::new(SqlExpr::ArrayLiteral(vec![
                SqlExpr::Literal(SqlValue::Int(1)),
                SqlExpr::Literal(SqlValue::Int(3)),
            ])),
        };
        let lowered = sql_expr_to_scan_filters(&any_eq);
        assert_eq!(lowered.len(), 1);
        assert_eq!(lowered[0].op, FilterOp::In);
        assert_eq!(lowered[0].field, "id");

        let all_ne = SqlExpr::QuantifiedCompare {
            left: Box::new(SqlExpr::Column {
                table: None,
                name: "id".into(),
            }),
            op: nodedb_sql::types::BinaryOp::Ne,
            all: true,
            right: Box::new(SqlExpr::ArrayLiteral(vec![SqlExpr::Literal(
                SqlValue::Int(1),
            )])),
        };
        let all_lowered = sql_expr_to_scan_filters(&all_ne);
        assert_eq!(all_lowered.len(), 1);
        assert_eq!(all_lowered[0].op, FilterOp::Expr);
    }

    #[test]
    fn logical_not_lowers_to_filter_op_not() {
        let not_in = SqlExpr::UnaryOp {
            op: nodedb_sql::types::UnaryOp::Not,
            expr: Box::new(SqlExpr::InList {
                expr: Box::new(SqlExpr::Column {
                    table: None,
                    name: "w".into(),
                }),
                list: vec![
                    SqlExpr::Literal(SqlValue::Int(1)),
                    SqlExpr::Literal(SqlValue::Null),
                ],
                negated: false,
            }),
        };
        let lowered = sql_expr_to_scan_filters(&not_in);
        assert_eq!(lowered.len(), 1);
        assert_eq!(lowered[0].op, FilterOp::Not);
        assert_eq!(lowered[0].clauses.len(), 1);
        assert_eq!(lowered[0].clauses[0][0].op, FilterOp::In);
    }
}
