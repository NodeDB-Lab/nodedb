// SPDX-License-Identifier: Apache-2.0

//! ORDER BY on a SELECT alias over a single-relation read.
//!
//! A scan sorts its stored rows. A document or timeseries scan sorts before
//! it evaluates the SELECT list, and a Control-Plane entry evaluates after
//! the rows return. A sort key that names a computed alias then reads a
//! column the row does not carry, so every row sorts as NULL and the rows
//! stay unsorted. The key sorts by the entry's expression instead, as
//! `ORDER BY <alias>` means in SQL.

use crate::error::{Result, SqlError};
use crate::types::plan::contains_sequence_accessor;
use crate::types::{
    LateralLoopPlan, LateralTopKPlan, Projection, SortKey, SqlExpr, SqlPlan, WindowSpec,
};

/// `keys` with each bare column reference that names a computed alias of
/// `projection` replaced by that entry's expression — both at the top level
/// (`ORDER BY x`) and inside compound expressions (`ORDER BY 0 - x`,
/// `ORDER BY abs(x)`).
///
/// A window alias stays: its window function fills the column before the
/// sort runs. An entry that calls a sequence function evaluates only on the
/// Control Plane after the sort, so a key referencing it is refused.
/// A substituted expression is not walked again, so a self-referencing alias
/// (`SELECT n + 1 AS n`) terminates cleanly.
pub(crate) fn sort_by_computed_expressions(
    keys: Vec<SortKey>,
    projection: &[Projection],
    window_functions: &[WindowSpec],
) -> Result<Vec<SortKey>> {
    keys.into_iter()
        .map(|key| {
            let expr = substitute_aliases(key.expr, projection, window_functions)?;
            Ok(SortKey { expr, ..key })
        })
        .collect()
}

/// Substitute aliases in `keys` for a join or lateral plan whose own body
/// emits raw merged rows without evaluating its SELECT-list entries: a join
/// with a star, a join whose projection will be cleared for a computed sort
/// key, or a lateral join. Any other join keeps its evaluated aliases and only
/// resolves positional scalar-item working keys.
pub(super) fn substitute_join_order_keys(
    plan: &SqlPlan,
    keys: Vec<SortKey>,
    clears_merged: bool,
) -> Result<Vec<SortKey>> {
    let has_star = |projection: &[Projection]| {
        projection
            .iter()
            .any(|p| matches!(p, Projection::Star | Projection::QualifiedStar(_)))
    };
    match plan {
        SqlPlan::Join { projection, .. } if has_star(projection) || clears_merged => {
            sort_by_computed_expressions(keys, projection, &[])
        }
        SqlPlan::LateralTopK(LateralTopKPlan { projection, .. })
        | SqlPlan::LateralLoop(LateralLoopPlan { projection, .. }) => {
            sort_by_computed_expressions(keys, projection, &[])
        }
        SqlPlan::Join { projection, .. } | SqlPlan::Subquery { projection, .. } => {
            substitute_scalar_order_keys(keys, projection)
        }
        _ => Ok(keys),
    }
}

/// Replace only positional scalar-item working keys in `keys` with their
/// corresponding expressions in `projection`. Leaves ordinary aliases alone.
fn substitute_scalar_order_keys(
    keys: Vec<SortKey>,
    projection: &[Projection],
) -> Result<Vec<SortKey>> {
    keys.into_iter()
        .map(|key| {
            let expr = match key.expr {
                SqlExpr::Column { table: None, name } => {
                    if let Some(index) =
                        crate::planner::subquery::parse_scalar_order_item_key(&name)
                    {
                        resolve_indexed_item(index, name, projection)?
                    } else {
                        SqlExpr::Column { table: None, name }
                    }
                }
                other => other,
            };
            Ok(SortKey { expr, ..key })
        })
        .collect()
}

fn resolve_indexed_item(index: usize, name: String, projection: &[Projection]) -> Result<SqlExpr> {
    match projection.get(index) {
        Some(Projection::Computed { expr, .. }) => Ok(expr.clone()),
        Some(Projection::CpComputed { expr, .. }) if contains_sequence_accessor(expr) => {
            Err(SqlError::Unsupported {
                detail: format!(
                    "ORDER BY names column {}, which calls a sequence function. The \
                     sequence value exists only after the rows are sorted. Order by a \
                     column instead",
                    index + 1
                ),
            })
        }
        Some(Projection::CpComputed { expr, .. }) => Ok(expr.clone()),
        _ => Ok(SqlExpr::Column { table: None, name }),
    }
}

/// Recursively replace bare `SqlExpr::Column { table: None, name }` nodes
/// matching a computed alias in `projection` with the alias's expression.
fn substitute_aliases(
    expr: SqlExpr,
    projection: &[Projection],
    window_functions: &[WindowSpec],
) -> Result<SqlExpr> {
    match expr {
        SqlExpr::Column { table: None, name } => {
            if let Some(index) = crate::planner::subquery::parse_scalar_order_item_key(&name) {
                return resolve_indexed_item(index, name, projection);
            }
            if window_functions.iter().any(|spec| spec.alias == name) {
                return Ok(SqlExpr::Column { table: None, name });
            }
            let entry = projection.iter().find_map(|p| match p {
                Projection::Computed { expr, alias } if alias == &name => Some((expr, false)),
                Projection::CpComputed { expr, alias } if alias == &name => Some((expr, true)),
                Projection::Computed { .. }
                | Projection::CpComputed { .. }
                | Projection::Column(_)
                | Projection::Star
                | Projection::QualifiedStar(_) => None,
            });
            match entry {
                None => Ok(SqlExpr::Column { table: None, name }),
                Some((alias_expr, true)) if contains_sequence_accessor(alias_expr) => {
                    Err(SqlError::Unsupported {
                        detail: format!(
                            "ORDER BY names '{name}', which calls a sequence function. The \
                             sequence value exists only after the rows are sorted. Order by a \
                             column instead"
                        ),
                    })
                }
                Some((alias_expr, _)) => Ok(alias_expr.clone()),
            }
        }
        SqlExpr::Column { .. } | SqlExpr::Literal(_) | SqlExpr::Wildcard => Ok(expr),
        SqlExpr::Subquery(_) => Ok(expr),
        SqlExpr::BinaryOp { left, op, right } => Ok(SqlExpr::BinaryOp {
            left: Box::new(substitute_aliases(*left, projection, window_functions)?),
            op,
            right: Box::new(substitute_aliases(*right, projection, window_functions)?),
        }),
        SqlExpr::UnaryOp { op, expr } => Ok(SqlExpr::UnaryOp {
            op,
            expr: Box::new(substitute_aliases(*expr, projection, window_functions)?),
        }),
        SqlExpr::Function {
            name,
            args,
            distinct,
        } => Ok(SqlExpr::Function {
            name,
            args: args
                .into_iter()
                .map(|arg| substitute_aliases(arg, projection, window_functions))
                .collect::<Result<Vec<_>>>()?,
            distinct,
        }),
        SqlExpr::Case {
            operand,
            when_then,
            else_expr,
        } => Ok(SqlExpr::Case {
            operand: operand
                .map(|e| substitute_aliases(*e, projection, window_functions).map(Box::new))
                .transpose()?,
            when_then: when_then
                .into_iter()
                .map(|(w, t)| {
                    Ok((
                        substitute_aliases(w, projection, window_functions)?,
                        substitute_aliases(t, projection, window_functions)?,
                    ))
                })
                .collect::<Result<Vec<_>>>()?,
            else_expr: else_expr
                .map(|e| substitute_aliases(*e, projection, window_functions).map(Box::new))
                .transpose()?,
        }),
        SqlExpr::Cast { expr, to_type } => Ok(SqlExpr::Cast {
            expr: Box::new(substitute_aliases(*expr, projection, window_functions)?),
            to_type,
        }),
        SqlExpr::IsNull { expr, negated } => Ok(SqlExpr::IsNull {
            expr: Box::new(substitute_aliases(*expr, projection, window_functions)?),
            negated,
        }),
        SqlExpr::InList {
            expr,
            list,
            negated,
        } => Ok(SqlExpr::InList {
            expr: Box::new(substitute_aliases(*expr, projection, window_functions)?),
            list: list
                .into_iter()
                .map(|item| substitute_aliases(item, projection, window_functions))
                .collect::<Result<Vec<_>>>()?,
            negated,
        }),
        SqlExpr::Between {
            expr,
            low,
            high,
            negated,
        } => Ok(SqlExpr::Between {
            expr: Box::new(substitute_aliases(*expr, projection, window_functions)?),
            low: Box::new(substitute_aliases(*low, projection, window_functions)?),
            high: Box::new(substitute_aliases(*high, projection, window_functions)?),
            negated,
        }),
        SqlExpr::Like {
            expr,
            pattern,
            escape,
            negated,
            case_insensitive,
        } => Ok(SqlExpr::Like {
            expr: Box::new(substitute_aliases(*expr, projection, window_functions)?),
            pattern: Box::new(substitute_aliases(*pattern, projection, window_functions)?),
            escape,
            negated,
            case_insensitive,
        }),
        SqlExpr::ArrayLiteral(items) => Ok(SqlExpr::ArrayLiteral(
            items
                .into_iter()
                .map(|item| substitute_aliases(item, projection, window_functions))
                .collect::<Result<Vec<_>>>()?,
        )),
        SqlExpr::QuantifiedCompare {
            left,
            op,
            all,
            right,
        } => Ok(SqlExpr::QuantifiedCompare {
            left: Box::new(substitute_aliases(*left, projection, window_functions)?),
            op,
            all,
            right: Box::new(substitute_aliases(*right, projection, window_functions)?),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::SqlValue;

    fn column(name: &str) -> SqlExpr {
        SqlExpr::Column {
            table: None,
            name: name.into(),
        }
    }

    fn key(name: &str) -> SortKey {
        SortKey {
            expr: column(name),
            ascending: false,
            nulls_first: false,
        }
    }

    #[test]
    fn a_computed_alias_sorts_by_its_expression() {
        let negated = SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Literal(SqlValue::Int(0))),
            op: crate::types::BinaryOp::Sub,
            right: Box::new(column("n")),
        };
        let projection = vec![
            Projection::Computed {
                expr: negated,
                alias: "neg".into(),
            },
            Projection::Star,
        ];
        let keys = sort_by_computed_expressions(vec![key("neg"), key("n")], &projection, &[])
            .expect("keys");
        assert!(matches!(keys[0].expr, SqlExpr::BinaryOp { .. }));
        assert!(!keys[0].ascending);
        assert!(matches!(&keys[1].expr, SqlExpr::Column { name, .. } if name == "n"));
    }

    #[test]
    fn a_sequence_alias_is_refused() {
        let projection = vec![Projection::CpComputed {
            expr: SqlExpr::Function {
                name: "nextval".into(),
                args: vec![SqlExpr::Literal(SqlValue::String("s".into()))],
                distinct: false,
            },
            alias: "n".into(),
        }];
        assert!(matches!(
            sort_by_computed_expressions(vec![key("n")], &projection, &[]),
            Err(SqlError::Unsupported { .. })
        ));
    }

    #[test]
    fn a_nested_computed_alias_is_substituted() {
        let times_ten = SqlExpr::BinaryOp {
            left: Box::new(column("n")),
            op: crate::types::BinaryOp::Mul,
            right: Box::new(SqlExpr::Literal(SqlValue::Int(10))),
        };
        let projection = vec![Projection::Computed {
            expr: times_ten,
            alias: "x".into(),
        }];
        let sub_key = SortKey {
            expr: SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Literal(SqlValue::Int(0))),
                op: crate::types::BinaryOp::Sub,
                right: Box::new(column("x")),
            },
            ascending: true,
            nulls_first: false,
        };
        let keys = sort_by_computed_expressions(vec![sub_key], &projection, &[]).expect("keys");
        let SqlExpr::BinaryOp { right, .. } = &keys[0].expr else {
            panic!("expected binary op, got {:?}", keys[0].expr);
        };
        assert!(matches!(
            right.as_ref(),
            SqlExpr::BinaryOp {
                op: crate::types::BinaryOp::Mul,
                ..
            }
        ));
    }

    #[test]
    fn a_self_referencing_alias_terminates() {
        let plus_one = SqlExpr::BinaryOp {
            left: Box::new(column("n")),
            op: crate::types::BinaryOp::Add,
            right: Box::new(SqlExpr::Literal(SqlValue::Int(1))),
        };
        let projection = vec![Projection::Computed {
            expr: plus_one,
            alias: "n".into(),
        }];
        let wrapped = SortKey {
            expr: SqlExpr::Function {
                name: "abs".into(),
                args: vec![column("n")],
                distinct: false,
            },
            ascending: false,
            nulls_first: false,
        };
        let keys = sort_by_computed_expressions(vec![wrapped], &projection, &[]).expect("keys");
        let SqlExpr::Function { args, .. } = &keys[0].expr else {
            panic!("expected function, got {:?}", keys[0].expr);
        };
        assert!(matches!(
            &args[0],
            SqlExpr::BinaryOp {
                op: crate::types::BinaryOp::Add,
                ..
            }
        ));
    }

    #[test]
    fn a_nested_sequence_alias_is_refused() {
        let projection = vec![Projection::CpComputed {
            expr: SqlExpr::Function {
                name: "nextval".into(),
                args: vec![SqlExpr::Literal(SqlValue::String("s".into()))],
                distinct: false,
            },
            alias: "seq".into(),
        }];
        let neg_seq = SortKey {
            expr: SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Literal(SqlValue::Int(0))),
                op: crate::types::BinaryOp::Sub,
                right: Box::new(column("seq")),
            },
            ascending: true,
            nulls_first: false,
        };
        assert!(matches!(
            sort_by_computed_expressions(vec![neg_seq], &projection, &[]),
            Err(SqlError::Unsupported { .. })
        ));
    }

    #[test]
    fn a_qualified_column_matching_an_alias_is_untouched() {
        let projection = vec![Projection::Computed {
            expr: SqlExpr::Literal(SqlValue::Int(42)),
            alias: "x".into(),
        }];
        let qualified = SortKey {
            expr: SqlExpr::Column {
                table: Some("t".into()),
                name: "x".into(),
            },
            ascending: true,
            nulls_first: false,
        };
        let keys = sort_by_computed_expressions(vec![qualified], &projection, &[]).expect("keys");
        assert!(matches!(
            &keys[0].expr,
            SqlExpr::Column { table: Some(t), name } if t == "t" && name == "x"
        ));
    }

    #[test]
    fn join_with_star_substitutes_renamed_order_by_alias() {
        let projection = vec![
            Projection::QualifiedStar("x".into()),
            Projection::Computed {
                expr: SqlExpr::Column {
                    table: Some("y".into()),
                    name: "n".into(),
                },
                alias: "yn".into(),
            },
        ];
        let dummy = Box::new(SqlPlan::ConstantResult {
            columns: Vec::new(),
            values: Vec::new(),
            cast_types: Vec::new(),
            volatile: false,
        });
        let join = SqlPlan::Join {
            left: dummy.clone(),
            right: dummy,
            on: vec![("x.id".into(), "y.id".into())],
            join_type: crate::types::JoinType::Inner,
            condition: None,
            limit: None,
            projection,
            filters: Vec::new(),
        };
        let keys = substitute_join_order_keys(&join, vec![key("yn")], false).expect("keys");
        assert!(
            matches!(
                &keys[0].expr,
                SqlExpr::Column { table: Some(t), name } if t == "y" && name == "n"
            ),
            "expected y.n, got {:?}",
            keys[0].expr
        );
    }
}
