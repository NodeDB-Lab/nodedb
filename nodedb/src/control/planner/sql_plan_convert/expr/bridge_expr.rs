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
            let comparisons = list
                .iter()
                .map(|item| BExpr::BinaryOp {
                    left: Box::new(target.clone()),
                    op: eq_op,
                    right: Box::new(convert_expr_inner(item, mode)),
                })
                .collect();
            BExpr::balanced_binary(comparisons, combine_op)
                .unwrap_or(BExpr::Literal(nodedb_types::Value::Bool(*negated)))
        }

        // `e LIKE pattern` — no direct evaluator variant; route through a
        // function call so the shared function dispatcher handles it.
        SqlExpr::Like {
            expr,
            pattern,
            escape,
            negated,
            case_insensitive,
        } => {
            let fn_name = if *case_insensitive { "ilike" } else { "like" };
            let mut args = vec![
                convert_expr_inner(expr, mode),
                convert_expr_inner(pattern, mode),
            ];
            if let Some(esc) = escape {
                args.push(BExpr::Literal(sql_value_to_nodedb_value(esc)));
            }
            let call = BExpr::Function {
                name: fn_name.into(),
                args,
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
#[path = "bridge_expr_tests.rs"]
mod tests;
