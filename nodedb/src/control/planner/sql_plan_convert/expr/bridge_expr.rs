// SPDX-License-Identifier: BUSL-1.1

use nodedb_sql::types::SqlExpr;

use super::super::value::sql_value_to_nodedb_value;

/// Convert a `nodedb_sql::types::SqlExpr` (parser AST) to a
/// `nodedb_query::expr::SqlExpr` (bridge evaluation type).
///
/// Column references use the **bare** name (no table qualifier) for
/// single-collection evaluation contexts (WHERE, CHECK, GENERATED).
/// For join contexts where the merged document uses qualified keys
/// (`"t1.col"`), use [`sql_expr_to_bridge_expr_qualified`] instead.
#[derive(Clone, Copy)]
enum QualifierMode {
    Bare,
    Qualified,
    TriggerOldNew,
}

pub(in crate::control::planner::sql_plan_convert) fn sql_expr_to_bridge_expr(
    expr: &SqlExpr,
) -> crate::bridge::expr_eval::SqlExpr {
    convert_expr_inner(expr, QualifierMode::Bare)
}

/// Like [`sql_expr_to_bridge_expr`] but qualifies column references
/// with their table name (`t.col` → `"t.col"`) for join merged docs.
pub(in crate::control::planner::sql_plan_convert) fn sql_expr_to_bridge_expr_qualified(
    expr: &SqlExpr,
) -> crate::bridge::expr_eval::SqlExpr {
    convert_expr_inner(expr, QualifierMode::Qualified)
}

/// Like [`sql_expr_to_bridge_expr`] for trigger `WHEN` clauses: maps `OLD.col`
/// to [`crate::bridge::expr_eval::SqlExpr::OldColumn`] and `NEW.col` / bare
/// columns to [`crate::bridge::expr_eval::SqlExpr::Column`].
pub(crate) fn sql_expr_to_trigger_expr(expr: &SqlExpr) -> crate::bridge::expr_eval::SqlExpr {
    convert_expr_inner(expr, QualifierMode::TriggerOldNew)
}

fn convert_expr_inner(expr: &SqlExpr, mode: QualifierMode) -> crate::bridge::expr_eval::SqlExpr {
    use crate::bridge::expr_eval::SqlExpr as BExpr;
    match expr {
        SqlExpr::Column { table, name } => {
            if matches!(mode, QualifierMode::TriggerOldNew)
                && table
                    .as_deref()
                    .is_some_and(|t| t.eq_ignore_ascii_case("old"))
            {
                return BExpr::OldColumn(name.clone());
            }
            // `EXCLUDED.col` references the row proposed for insertion in
            // `INSERT ... ON CONFLICT DO UPDATE`. Emit the dedicated
            // variant so the upsert handler can resolve against the
            // incoming row via `eval_with_excluded`. The table qualifier
            // comes in already-normalized (lowercased) from the parser.
            if table
                .as_deref()
                .is_some_and(|t| t.eq_ignore_ascii_case("excluded"))
            {
                return BExpr::ExcludedColumn(name.clone());
            }
            if matches!(mode, QualifierMode::Qualified) {
                BExpr::Column(nodedb_sql::planner::qualified_name(table.as_deref(), name))
            } else {
                BExpr::Column(name.clone())
            }
        }
        SqlExpr::Literal(v) => BExpr::Literal(sql_value_to_nodedb_value(v)),
        SqlExpr::BinaryOp { left, op, right } => BExpr::BinaryOp {
            left: Box::new(convert_expr_inner(left, mode)),
            op: convert_binary_op(*op),
            right: Box::new(convert_expr_inner(right, mode)),
        },
        SqlExpr::QuantifiedCompare {
            left,
            op,
            all,
            right,
        } => BExpr::QuantifiedCompare {
            left: Box::new(convert_expr_inner(left, mode)),
            op: convert_binary_op(*op),
            all: *all,
            right: Box::new(convert_expr_inner(right, mode)),
        },
        SqlExpr::Function { name, args, .. } => BExpr::Function {
            name: name.clone(),
            args: args.iter().map(|a| convert_expr_inner(a, mode)).collect(),
        },
        SqlExpr::Case {
            operand,
            when_then,
            else_expr,
        } => BExpr::Case {
            operand: operand
                .as_ref()
                .map(|e| Box::new(convert_expr_inner(e, mode))),
            when_thens: when_then
                .iter()
                .map(|(w, t)| (convert_expr_inner(w, mode), convert_expr_inner(t, mode)))
                .collect(),
            else_expr: else_expr
                .as_ref()
                .map(|e| Box::new(convert_expr_inner(e, mode))),
        },
        SqlExpr::Cast { expr, to_type } => {
            // A name no runtime cast covers casts to text. A `DECIMAL(p,s)`
            // typmod the resolver refused never reaches here.
            let cast_type = crate::bridge::expr_eval::CastType::from_type_name(to_type)
                .unwrap_or(crate::bridge::expr_eval::CastType::String);
            BExpr::Cast {
                expr: Box::new(convert_expr_inner(expr, mode)),
                to_type: cast_type,
            }
        }
        // `*` is the whole row: `to_jsonb(*)` reads the row document.
        SqlExpr::Wildcard => BExpr::Column(nodedb_query::expr::WHOLE_ROW_COLUMN.into()),

        // `-e` negates a number. `NOT e` is the shared boolean-only lowering.
        SqlExpr::UnaryOp {
            op: nodedb_sql::types::UnaryOp::Neg,
            expr,
        } => BExpr::Negate(Box::new(convert_expr_inner(expr, mode))),
        SqlExpr::UnaryOp {
            op: nodedb_sql::types::UnaryOp::Not,
            expr,
        } => BExpr::logical_not(convert_expr_inner(expr, mode)),

        // `e IS NULL` / `e IS NOT NULL` — direct passthrough.
        SqlExpr::IsNull { expr, negated } => BExpr::IsNull {
            expr: Box::new(convert_expr_inner(expr, mode)),
            negated: *negated,
        },

        // `e BETWEEN low AND high` desugars to `e >= low AND e <= high`
        // (or `e < low OR e > high` when negated). The evaluator has no
        // native Between variant, so the planner must lower it here.
        SqlExpr::Between {
            expr,
            low,
            high,
            negated,
        } => {
            let e = convert_expr_inner(expr, mode);
            let l = convert_expr_inner(low, mode);
            let h = convert_expr_inner(high, mode);
            if *negated {
                let lt = BExpr::BinaryOp {
                    left: Box::new(e.clone()),
                    op: crate::bridge::expr_eval::BinaryOp::Lt,
                    right: Box::new(l),
                };
                let gt = BExpr::BinaryOp {
                    left: Box::new(e),
                    op: crate::bridge::expr_eval::BinaryOp::Gt,
                    right: Box::new(h),
                };
                BExpr::BinaryOp {
                    left: Box::new(lt),
                    op: crate::bridge::expr_eval::BinaryOp::Or,
                    right: Box::new(gt),
                }
            } else {
                let ge = BExpr::BinaryOp {
                    left: Box::new(e.clone()),
                    op: crate::bridge::expr_eval::BinaryOp::GtEq,
                    right: Box::new(l),
                };
                let le = BExpr::BinaryOp {
                    left: Box::new(e),
                    op: crate::bridge::expr_eval::BinaryOp::LtEq,
                    right: Box::new(h),
                };
                BExpr::BinaryOp {
                    left: Box::new(ge),
                    op: crate::bridge::expr_eval::BinaryOp::And,
                    right: Box::new(le),
                }
            }
        }

        // `e IN (a, b, c)` desugars to `e = a OR e = b OR e = c` — each
        // element may itself be a non-literal expression, so we must
        // recursively convert and OR the comparisons together. `NOT IN`
        // is `e <> a AND e <> b AND e <> c`.
        SqlExpr::InList {
            expr,
            list,
            negated,
        } => {
            let target = convert_expr_inner(expr, mode);
            if list.is_empty() {
                // Empty list: `e IN ()` = false, `e NOT IN ()` = true.
                return BExpr::Literal(nodedb_types::Value::Bool(*negated));
            }
            let (eq_op, combine_op) = if *negated {
                (
                    crate::bridge::expr_eval::BinaryOp::NotEq,
                    crate::bridge::expr_eval::BinaryOp::And,
                )
            } else {
                (
                    crate::bridge::expr_eval::BinaryOp::Eq,
                    crate::bridge::expr_eval::BinaryOp::Or,
                )
            };
            list.iter()
                .map(|item| BExpr::BinaryOp {
                    left: Box::new(target.clone()),
                    op: eq_op,
                    right: Box::new(convert_expr_inner(item, mode)),
                })
                .reduce(|acc, next| BExpr::BinaryOp {
                    left: Box::new(acc),
                    op: combine_op,
                    right: Box::new(next),
                })
                // Unreachable: `list.is_empty()` returns early above.
                .unwrap_or(BExpr::Literal(nodedb_types::Value::Bool(*negated)))
        }

        // `e LIKE pattern` — no direct evaluator variant; route through a
        // function call so the shared function dispatcher handles it.
        SqlExpr::Like {
            expr,
            pattern,
            negated,
            case_insensitive,
        } => {
            let fn_name = if *case_insensitive { "ilike" } else { "like" };
            let call = BExpr::Function {
                name: fn_name.into(),
                args: vec![
                    convert_expr_inner(expr, mode),
                    convert_expr_inner(pattern, mode),
                ],
            };
            if *negated {
                BExpr::Negate(Box::new(call))
            } else {
                call
            }
        }

        // `ARRAY[a, b, ...]`: an array of literals folds to one `Value::Array`
        // literal, so functions like `pg_json_has_any_key` receive a real
        // array argument. An array with any other element lowers to a
        // `make_array` call, which builds the array per row from the
        // evaluated elements.
        SqlExpr::ArrayLiteral(elems) => {
            let lowered: Vec<BExpr> = elems
                .iter()
                .map(|elem| convert_expr_inner(elem, mode))
                .collect();
            let literals: Option<Vec<nodedb_types::Value>> = lowered
                .iter()
                .map(|elem| {
                    if let BExpr::Literal(v) = elem {
                        Some(v.clone())
                    } else {
                        None
                    }
                })
                .collect();
            match literals {
                Some(values) => BExpr::Literal(nodedb_types::Value::Array(values)),
                None => BExpr::Function {
                    name: "make_array".into(),
                    args: lowered,
                },
            }
        }

        _ => BExpr::Literal(nodedb_types::Value::Null),
    }
}

fn convert_binary_op(op: nodedb_sql::types::BinaryOp) -> crate::bridge::expr_eval::BinaryOp {
    use crate::bridge::expr_eval::BinaryOp as B;
    use nodedb_sql::types::BinaryOp as S;
    match op {
        S::Add => B::Add,
        S::Sub => B::Sub,
        S::Mul => B::Mul,
        S::Div => B::Div,
        S::Mod => B::Mod,
        S::Eq => B::Eq,
        S::Ne => B::NotEq,
        S::Gt => B::Gt,
        S::Ge => B::GtEq,
        S::Lt => B::Lt,
        S::Le => B::LtEq,
        S::And => B::And,
        S::Or => B::Or,
        S::Concat => B::Concat,
        S::IsDistinctFrom => B::IsDistinctFrom,
        S::IsNotDistinctFrom => B::IsNotDistinctFrom,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use nodedb_sql::types::SqlValue;
    use nodedb_types::Value;

    use super::*;

    fn col(name: &str) -> SqlExpr {
        SqlExpr::Column {
            table: None,
            name: name.into(),
        }
    }

    fn row() -> Value {
        Value::Object(HashMap::from([
            ("n".to_string(), Value::Integer(7)),
            ("name".to_string(), Value::String("Alice".into())),
        ]))
    }

    #[test]
    fn an_array_with_a_column_element_is_built_per_row() {
        let expr = SqlExpr::ArrayLiteral(vec![col("n"), SqlExpr::Literal(SqlValue::Int(1))]);
        let lowered = sql_expr_to_bridge_expr(&expr);
        assert_eq!(
            lowered
                .eval(&row(), &nodedb_crs::CrsContext::builtin_only())
                .expect("eval"),
            Value::Array(vec![Value::Integer(7), Value::Integer(1)])
        );
    }

    #[test]
    fn a_column_cast_to_uuid_or_decimal_evaluates_typed() {
        let uuid = "550e8400-e29b-41d4-a716-446655440000";
        let row = Value::Object(HashMap::from([
            ("u".to_string(), Value::String(uuid.into())),
            ("d".to_string(), Value::String("12.345".into())),
        ]));
        let cast = |name: &str, to_type: &str| SqlExpr::Cast {
            expr: Box::new(col(name)),
            to_type: to_type.into(),
        };
        let eval = |e: SqlExpr| {
            sql_expr_to_bridge_expr(&e)
                .eval(&row, &nodedb_crs::CrsContext::builtin_only())
                .expect("eval")
        };
        assert_eq!(eval(cast("u", "UUID")), Value::Uuid(uuid.into()));
        assert_eq!(
            eval(cast("d", "NUMERIC(5,2)")),
            Value::Decimal("12.35".parse().expect("decimal"))
        );
    }

    #[test]
    fn an_array_of_literals_folds_to_one_literal() {
        let expr = SqlExpr::ArrayLiteral(vec![
            SqlExpr::Literal(SqlValue::Int(1)),
            SqlExpr::Literal(SqlValue::Int(2)),
        ]);
        assert_eq!(
            sql_expr_to_bridge_expr(&expr),
            crate::bridge::expr_eval::SqlExpr::Literal(Value::Array(vec![
                Value::Integer(1),
                Value::Integer(2)
            ]))
        );
    }

    #[test]
    fn like_and_not_like_evaluate_through_the_like_function() {
        let like = |negated, case_insensitive, pattern: &str| SqlExpr::Like {
            expr: Box::new(col("name")),
            pattern: Box::new(SqlExpr::Literal(SqlValue::String(pattern.into()))),
            negated,
            case_insensitive,
        };
        let eval = |e: SqlExpr| {
            sql_expr_to_bridge_expr(&e)
                .eval(&row(), &nodedb_crs::CrsContext::builtin_only())
                .expect("eval")
        };
        assert_eq!(eval(like(false, false, "Al%")), Value::Bool(true));
        assert_eq!(eval(like(true, false, "Al%")), Value::Bool(false));
        assert_eq!(eval(like(false, true, "al%")), Value::Bool(true));
        assert_eq!(eval(like(false, false, "al%")), Value::Bool(false));
    }

    #[test]
    fn not_is_boolean_only_and_minus_still_negates() {
        use nodedb_sql::types::UnaryOp::{Neg, Not};
        let unary = |op, operand: SqlExpr| SqlExpr::UnaryOp {
            op,
            expr: Box::new(operand),
        };
        let lit = SqlExpr::Literal;
        let eval = |e: SqlExpr| {
            sql_expr_to_bridge_expr(&e)
                .eval(&row(), &nodedb_crs::CrsContext::builtin_only())
                .expect("eval")
        };
        assert_eq!(
            eval(unary(Not, lit(SqlValue::Bool(true)))),
            Value::Bool(false)
        );
        assert_eq!(
            eval(unary(Not, lit(SqlValue::Bool(false)))),
            Value::Bool(true)
        );
        assert_eq!(eval(unary(Not, lit(SqlValue::Null))), Value::Null);
        // A number the planner cannot type statically never comes back negated.
        assert_eq!(eval(unary(Not, col("n"))), Value::Bool(false));
        assert_eq!(eval(unary(Neg, col("n"))), Value::Integer(-7));
        let n_is_one = SqlExpr::BinaryOp {
            left: Box::new(col("n")),
            op: nodedb_sql::types::BinaryOp::Eq,
            right: Box::new(lit(SqlValue::Int(1))),
        };
        assert_eq!(eval(unary(Not, n_is_one)), Value::Bool(true));
    }

    #[test]
    fn quantified_compare_bridges_and_evaluates_3vl() {
        let eq_any = SqlExpr::QuantifiedCompare {
            left: Box::new(col("n")),
            op: nodedb_sql::types::BinaryOp::Eq,
            all: false,
            right: Box::new(SqlExpr::ArrayLiteral(vec![
                SqlExpr::Literal(SqlValue::Int(7)),
                SqlExpr::Literal(SqlValue::Null),
            ])),
        };
        let eval = |e: SqlExpr| {
            sql_expr_to_bridge_expr(&e)
                .eval(&row(), &nodedb_crs::CrsContext::builtin_only())
                .expect("eval")
        };
        assert_eq!(eval(eq_any), Value::Bool(true));

        let miss_with_null = SqlExpr::QuantifiedCompare {
            left: Box::new(col("n")),
            op: nodedb_sql::types::BinaryOp::Eq,
            all: false,
            right: Box::new(SqlExpr::ArrayLiteral(vec![
                SqlExpr::Literal(SqlValue::Int(9)),
                SqlExpr::Literal(SqlValue::Null),
            ])),
        };
        assert_eq!(eval(miss_with_null.clone()), Value::Null);
        assert_eq!(
            eval(SqlExpr::UnaryOp {
                op: nodedb_sql::types::UnaryOp::Not,
                expr: Box::new(miss_with_null),
            }),
            Value::Null
        );
    }
}
