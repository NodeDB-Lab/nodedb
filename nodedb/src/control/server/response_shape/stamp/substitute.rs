// SPDX-License-Identifier: BUSL-1.1

//! Replaces every sequence accessor call in an expression with the value the
//! session's registry hands back for the current row.
//!
//! The walk is exhaustive over [`SqlExpr`] and resolves arguments before the
//! call that holds them, so an accessor nested inside another accessor's
//! argument runs first. Sibling calls run left to right, which is the order
//! `nextval` then `currval` in one SELECT list relies on.

use nodedb_types::Value;

use crate::bridge::expr_eval::{BinaryOp, SqlExpr};
use crate::control::sequence::SequenceAccess;

/// Resolve every sequence accessor call in `expr` against `row`, returning
/// an expression with each call replaced by its integer result.
pub(crate) fn resolve_accessors(
    expr: &SqlExpr,
    row: &Value,
    access: &dyn SequenceAccess,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<SqlExpr> {
    match expr {
        SqlExpr::Column(_)
        | SqlExpr::Literal(_)
        | SqlExpr::OldColumn(_)
        | SqlExpr::ExcludedColumn(_) => Ok(expr.clone()),
        // An operand, branch or item the result does not depend on keeps its
        // accessors unrun. A value read to decide that stays as a literal, so
        // it is computed once.
        SqlExpr::BinaryOp {
            left,
            op: op @ (BinaryOp::And | BinaryOp::Or),
            right,
        } => {
            let left = resolve_accessors(left, row, access, crs)?.eval(row, crs)?;
            if matches!(
                (op, &left),
                (BinaryOp::And, Value::Bool(false)) | (BinaryOp::Or, Value::Bool(true))
            ) {
                return Ok(SqlExpr::Literal(left));
            }
            Ok(SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Literal(left)),
                op: *op,
                right: Box::new(resolve_accessors(right, row, access, crs)?),
            })
        }
        SqlExpr::BinaryOp { left, op, right } => Ok(SqlExpr::BinaryOp {
            left: Box::new(resolve_accessors(left, row, access, crs)?),
            op: *op,
            right: Box::new(resolve_accessors(right, row, access, crs)?),
        }),
        SqlExpr::QuantifiedCompare {
            left,
            op,
            all,
            right,
        } => Ok(SqlExpr::QuantifiedCompare {
            left: Box::new(resolve_accessors(left, row, access, crs)?),
            op: *op,
            all: *all,
            right: Box::new(resolve_accessors(right, row, access, crs)?),
        }),
        SqlExpr::Negate(inner) => Ok(SqlExpr::Negate(Box::new(resolve_accessors(
            inner, row, access, crs,
        )?))),
        SqlExpr::Cast { expr, to_type } => Ok(SqlExpr::Cast {
            expr: Box::new(resolve_accessors(expr, row, access, crs)?),
            to_type: *to_type,
        }),
        SqlExpr::Case {
            operand,
            when_thens,
            else_expr,
        } => {
            let operand = match operand {
                Some(operand) => Some(Box::new(SqlExpr::Literal(
                    resolve_accessors(operand, row, access, crs)?.eval(row, crs)?,
                ))),
                None => None,
            };
            for (when, then) in when_thens {
                let when = resolve_accessors(when, row, access, crs)?.eval(row, crs)?;
                // The evaluator decides the match, over this arm alone.
                let probe = SqlExpr::Case {
                    operand: operand.clone(),
                    when_thens: vec![(SqlExpr::Literal(when), SqlExpr::Literal(Value::Bool(true)))],
                    else_expr: None,
                };
                if probe.eval(row, crs)? == Value::Bool(true) {
                    return resolve_accessors(then, row, access, crs);
                }
            }
            match else_expr {
                Some(else_expr) => resolve_accessors(else_expr, row, access, crs),
                None => Ok(SqlExpr::Literal(Value::Null)),
            }
        }
        SqlExpr::Coalesce(items) => first_non_null(items, row, access, crs),
        SqlExpr::NullIf(left, right) => Ok(SqlExpr::NullIf(
            Box::new(resolve_accessors(left, row, access, crs)?),
            Box::new(resolve_accessors(right, row, access, crs)?),
        )),
        SqlExpr::IsNull { expr, negated } => Ok(SqlExpr::IsNull {
            expr: Box::new(resolve_accessors(expr, row, access, crs)?),
            negated: *negated,
        }),
        SqlExpr::Function { name, args } if name.eq_ignore_ascii_case("coalesce") => {
            first_non_null(args, row, access, crs)
        }
        SqlExpr::Function { name, args } => {
            let args = resolve_list(args, row, access, crs)?;
            let lowered = name.to_ascii_lowercase();
            match lowered.as_str() {
                "nextval" => {
                    let sequence = sequence_name(&lowered, &args, row, crs)?;
                    Ok(SqlExpr::Literal(Value::Integer(access.nextval(&sequence)?)))
                }
                "currval" => {
                    let sequence = sequence_name(&lowered, &args, row, crs)?;
                    Ok(SqlExpr::Literal(Value::Integer(access.currval(&sequence)?)))
                }
                "setval" => {
                    let (sequence, value) = setval_args(&args, row, crs)?;
                    Ok(SqlExpr::Literal(Value::Integer(
                        access.setval(&sequence, value)?,
                    )))
                }
                _ => Ok(SqlExpr::Function {
                    name: name.clone(),
                    args,
                }),
            }
        }
    }
}

/// `COALESCE` over `items`, resolving no item after the first non-null one.
fn first_non_null(
    items: &[SqlExpr],
    row: &Value,
    access: &dyn SequenceAccess,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<SqlExpr> {
    for item in items {
        let value = resolve_accessors(item, row, access, crs)?.eval(row, crs)?;
        if value != Value::Null {
            return Ok(SqlExpr::Literal(value));
        }
    }
    Ok(SqlExpr::Literal(Value::Null))
}

fn resolve_list(
    items: &[SqlExpr],
    row: &Value,
    access: &dyn SequenceAccess,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<Vec<SqlExpr>> {
    items
        .iter()
        .map(|item| resolve_accessors(item, row, access, crs))
        .collect()
}

/// The single sequence-name argument of `nextval` / `currval`, evaluated
/// against the row.
fn sequence_name(
    function: &str,
    args: &[SqlExpr],
    row: &Value,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<String> {
    let [arg] = args else {
        return Err(crate::Error::PlanError {
            detail: format!(
                "{function}() takes exactly one argument, the sequence name; got {}",
                args.len()
            ),
        });
    };
    match arg.eval(row, crs)? {
        Value::String(name) => Ok(name),
        other => Err(crate::Error::PlanError {
            detail: format!(
                "{function}() argument must evaluate to a sequence name (text); got {other:?}"
            ),
        }),
    }
}

/// The `(name, value)` arguments of `setval`, both evaluated against the row.
fn setval_args(
    args: &[SqlExpr],
    row: &Value,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<(String, i64)> {
    let [name_arg, value_arg] = args else {
        return Err(crate::Error::PlanError {
            detail: format!(
                "setval() takes exactly two arguments, the sequence name and the value; got {}",
                args.len()
            ),
        });
    };
    let name = match name_arg.eval(row, crs)? {
        Value::String(name) => name,
        other => {
            return Err(crate::Error::PlanError {
                detail: format!(
                    "setval() first argument must evaluate to a sequence name (text); got {other:?}"
                ),
            });
        }
    };
    let value = coerce_i64(&value_arg.eval(row, crs)?).ok_or_else(|| crate::Error::PlanError {
        detail: "setval() second argument must evaluate to a bigint".to_string(),
    })?;
    Ok((name, value))
}

/// An integer from an evaluated cell: an integer as is, a float with no
/// fraction inside `i64`, or text that parses as one.
fn coerce_i64(value: &Value) -> Option<i64> {
    match value {
        Value::Integer(i) => Some(*i),
        Value::Float(f) if f.fract() == 0.0 && f.abs() < i64::MAX as f64 => Some(*f as i64),
        Value::String(s) => s.trim().parse::<i64>().ok(),
        _ => None,
    }
}

#[cfg(test)]
#[path = "substitute_tests.rs"]
mod tests;
