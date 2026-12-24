// SPDX-License-Identifier: Apache-2.0

//! Group-row column qualification.

use nodedb_query::working_field::is_working_field;

use crate::types::SqlExpr;

/// How an expression over the input relations reads a finalized group row.
pub(super) struct GroupRowNames {
    /// `((table qualifier, key name), row name)` of each GROUP BY key.
    pub renames: Vec<((Option<String>, String), String)>,
}

/// `expr` read from a finalized group row.
///
/// Each computed GROUP BY key in `expr` is already bound to its key name
/// (`group_0`). A reference under a working qualifier reads a scalar
/// subquery's value and keeps it. Every other column reference is stripped
/// of its table qualifier and renamed to the name the row carries it under.
pub(super) fn group_row_columns(expr: SqlExpr, names: &GroupRowNames) -> SqlExpr {
    let go = |e: SqlExpr| group_row_columns(e, names);
    let go_box = |e: Box<SqlExpr>| Box::new(group_row_columns(*e, names));
    match expr {
        // A scalar subquery's value sits beside the group row under its
        // working qualifier, which the joined row keys it by.
        SqlExpr::Column {
            table: Some(table),
            name,
        } if is_working_field(&table) => SqlExpr::Column {
            table: Some(table),
            name,
        },
        SqlExpr::Column { table, name } => {
            let renamed = table
                .as_ref()
                .and_then(|req_table| {
                    names
                        .renames
                        .iter()
                        .find(|((t, k), _)| t.as_deref() == Some(req_table.as_str()) && k == &name)
                        .map(|(_, to)| to.clone())
                })
                .or_else(|| {
                    names
                        .renames
                        .iter()
                        .find(|((t, k), _)| k == &name && (table.is_none() || t.is_none()))
                        .map(|(_, to)| to.clone())
                })
                .unwrap_or(name);
            SqlExpr::Column {
                table: None,
                name: renamed,
            }
        }
        SqlExpr::Function {
            name,
            args,
            distinct,
        } => SqlExpr::Function {
            name,
            args: args.into_iter().map(go).collect(),
            distinct,
        },
        SqlExpr::BinaryOp { left, op, right } => SqlExpr::BinaryOp {
            left: go_box(left),
            op,
            right: go_box(right),
        },
        SqlExpr::QuantifiedCompare {
            left,
            op,
            all,
            right,
        } => SqlExpr::QuantifiedCompare {
            left: go_box(left),
            op,
            all,
            right: go_box(right),
        },
        SqlExpr::UnaryOp { op, expr } => SqlExpr::UnaryOp {
            op,
            expr: go_box(expr),
        },
        SqlExpr::Cast { expr, to_type } => SqlExpr::Cast {
            expr: go_box(expr),
            to_type,
        },
        SqlExpr::IsNull { expr, negated } => SqlExpr::IsNull {
            expr: go_box(expr),
            negated,
        },
        SqlExpr::Case {
            operand,
            when_then,
            else_expr,
        } => SqlExpr::Case {
            operand: operand.map(go_box),
            when_then: when_then
                .into_iter()
                .map(|(when, then)| (go(when), go(then)))
                .collect(),
            else_expr: else_expr.map(go_box),
        },
        SqlExpr::InList {
            expr,
            list,
            negated,
        } => SqlExpr::InList {
            expr: go_box(expr),
            list: list.into_iter().map(go).collect(),
            negated,
        },
        SqlExpr::Between {
            expr,
            low,
            high,
            negated,
        } => SqlExpr::Between {
            expr: go_box(expr),
            low: go_box(low),
            high: go_box(high),
            negated,
        },
        SqlExpr::Like {
            expr,
            pattern,
            escape,
            negated,
            case_insensitive,
        } => SqlExpr::Like {
            expr: go_box(expr),
            pattern: go_box(pattern),
            escape,
            negated,
            case_insensitive,
        },
        SqlExpr::ArrayLiteral(items) => SqlExpr::ArrayLiteral(items.into_iter().map(go).collect()),
        SqlExpr::Literal(_) | SqlExpr::Subquery(_) | SqlExpr::Wildcard => expr,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn qualified_group_keys_match_table_before_bare_name() {
        let names = GroupRowNames {
            renames: vec![
                ((Some("a".into()), "id".into()), "aid".into()),
                ((Some("b".into()), "id".into()), "bid".into()),
            ],
        };
        let col_a = SqlExpr::Column {
            table: Some("a".into()),
            name: "id".into(),
        };
        let col_b = SqlExpr::Column {
            table: Some("b".into()),
            name: "id".into(),
        };
        assert!(matches!(
            group_row_columns(col_a, &names),
            SqlExpr::Column { table: None, name } if name == "aid"
        ));
        assert!(matches!(
            group_row_columns(col_b, &names),
            SqlExpr::Column { table: None, name } if name == "bid"
        ));
    }
}
