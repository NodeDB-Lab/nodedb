// SPDX-License-Identifier: BUSL-1.1

//! Numeric literal parsing and binary operator evaluation for procedural
//! constant expressions.

use nodedb_query::Truth;
use nodedb_types::Value;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use sqlparser::ast::BinaryOperator;

use super::ConstEvalError;

/// Parse a numeric SQL literal into an exact integer, exact decimal, or float.
///
/// Mirrors `nodedb-sql`'s numeric literal routing:
/// - `i64` integers → `Value::Integer`.
/// - Exponents (`e`/`E`) → `Value::Float`.
/// - Fractional numbers without an exponent → `Value::Decimal` when representable,
///   falling back to `Value::Float`.
/// - Wide digit-only integers past `i64::MAX` → exact `Value::Decimal` up to
///   `Decimal::MAX`.
pub(super) fn parse_numeric_literal(text: &str) -> Option<Value> {
    let unsigned = text
        .strip_prefix('-')
        .or_else(|| text.strip_prefix('+'))
        .unwrap_or(text);
    let first = *unsigned.as_bytes().first()?;
    if !first.is_ascii_digit() && first != b'.' {
        return None;
    }
    if let Ok(i) = text.parse::<i64>() {
        return Some(Value::Integer(i));
    }
    if unsigned.contains('e') || unsigned.contains('E') {
        return text.parse::<f64>().ok().map(Value::Float);
    }
    let decimal_text = text.strip_prefix('+').unwrap_or(text);
    if unsigned.contains('.') {
        if let Ok(d) = Decimal::from_str_exact(decimal_text) {
            return Some(Value::Decimal(d));
        }
        return text.parse::<f64>().ok().map(Value::Float);
    }
    if unsigned.bytes().all(|b| b.is_ascii_digit()) {
        return Decimal::from_str_exact(decimal_text)
            .ok()
            .map(Value::Decimal);
    }
    None
}

fn eval_decimal_binary_op(
    a: Decimal,
    op: &BinaryOperator,
    b: Decimal,
) -> Result<Option<Value>, ConstEvalError> {
    use BinaryOperator::*;

    match op {
        Plus => Ok(a.checked_add(b).map(Value::Decimal)),
        Minus => Ok(a.checked_sub(b).map(Value::Decimal)),
        Multiply => Ok(a.checked_mul(b).map(Value::Decimal)),
        Divide if b.is_zero() => Err(ConstEvalError::DivisionByZero),
        Divide => Ok(nodedb_query::numeric_div::numeric_div(a, b).map(Value::Decimal)),
        Modulo if b.is_zero() => Err(ConstEvalError::DivisionByZero),
        Modulo => Ok(nodedb_query::numeric_div::numeric_rem(a, b).map(Value::Decimal)),
        Gt => Ok(Some(Value::Bool(a > b))),
        GtEq => Ok(Some(Value::Bool(a >= b))),
        Lt => Ok(Some(Value::Bool(a < b))),
        LtEq => Ok(Some(Value::Bool(a <= b))),
        Eq => Ok(Some(Value::Bool(a == b))),
        NotEq => Ok(Some(Value::Bool(a != b))),
        _ => Ok(None),
    }
}

fn eval_sql_order_compare(l: &Value, op: &BinaryOperator, r: &Value) -> Option<Value> {
    use BinaryOperator::*;

    let ord = l.sql_order(r)?;
    Some(Value::Bool(match op {
        Gt => ord.is_gt(),
        GtEq => ord.is_ge(),
        Lt => ord.is_lt(),
        LtEq => ord.is_le(),
        Eq => ord.is_eq(),
        NotEq => ord.is_ne(),
        _ => return None,
    }))
}

pub(super) fn eval_binary_op(
    l: &Value,
    op: &BinaryOperator,
    r: &Value,
) -> Result<Option<Value>, ConstEvalError> {
    use BinaryOperator::*;

    if matches!(op, And | Or) {
        let (Some(lt), Some(rt)) = (Truth::from_value(l), Truth::from_value(r)) else {
            return Ok(None);
        };
        let truth = if matches!(op, And) {
            lt.and(rt)
        } else {
            lt.or(rt)
        };
        return Ok(Some(truth.to_value()));
    }

    if (l.is_null() || r.is_null()) && matches!(op, Gt | GtEq | Lt | LtEq | Eq | NotEq) {
        return Ok(Some(Value::Null));
    }

    match (l, r) {
        (Value::Integer(a), Value::Integer(b)) => match op {
            Plus => Ok(a.checked_add(*b).map(Value::Integer)),
            Minus => Ok(a.checked_sub(*b).map(Value::Integer)),
            Multiply => Ok(a.checked_mul(*b).map(Value::Integer)),
            Divide if *b != 0 => Ok(a.checked_div(*b).map(Value::Integer)),
            Divide => Err(ConstEvalError::DivisionByZero),
            Modulo if *b != 0 => Ok(a.checked_rem(*b).map(Value::Integer)),
            Modulo => Err(ConstEvalError::DivisionByZero),
            Gt => Ok(Some(Value::Bool(a > b))),
            GtEq => Ok(Some(Value::Bool(a >= b))),
            Lt => Ok(Some(Value::Bool(a < b))),
            LtEq => Ok(Some(Value::Bool(a <= b))),
            Eq => Ok(Some(Value::Bool(a == b))),
            NotEq => Ok(Some(Value::Bool(a != b))),
            _ => Ok(None),
        },
        (Value::Decimal(a), Value::Decimal(b)) => eval_decimal_binary_op(*a, op, *b),
        (Value::Decimal(a), Value::Integer(b)) => eval_decimal_binary_op(*a, op, Decimal::from(*b)),
        (Value::Integer(a), Value::Decimal(b)) => eval_decimal_binary_op(Decimal::from(*a), op, *b),
        (Value::Float(a), Value::Float(b)) => match op {
            Plus => Ok(Some(Value::Float(a + b))),
            Minus => Ok(Some(Value::Float(a - b))),
            Multiply => Ok(Some(Value::Float(a * b))),
            // Non-finite divisor (NaN/Infinity) is unsupported input, not a
            // zero-divisor — keeps folding to `None` as before.
            Divide if !b.is_finite() => Ok(None),
            Divide if *b == 0.0 => Err(ConstEvalError::DivisionByZero),
            Divide => {
                let result = a / b;
                if result.is_finite() {
                    Ok(Some(Value::Float(result)))
                } else {
                    Ok(None)
                }
            }
            Gt => Ok(Some(Value::Bool(a > b))),
            GtEq => Ok(Some(Value::Bool(a >= b))),
            Lt => Ok(Some(Value::Bool(a < b))),
            LtEq => Ok(Some(Value::Bool(a <= b))),
            Eq => Ok(Some(Value::Bool(a == b))),
            NotEq => Ok(Some(Value::Bool(a != b))),
            _ => Ok(None),
        },
        (Value::Decimal(_), Value::Float(_))
        | (Value::Float(_), Value::Decimal(_))
        | (Value::Integer(_), Value::Float(_))
        | (Value::Float(_), Value::Integer(_))
            if matches!(op, Gt | GtEq | Lt | LtEq | Eq | NotEq) =>
        {
            Ok(eval_sql_order_compare(l, op, r))
        }
        (Value::Decimal(a), Value::Float(b)) => match a.to_f64() {
            Some(fa) => eval_binary_op(&Value::Float(fa), op, &Value::Float(*b)),
            None => Ok(None),
        },
        (Value::Float(a), Value::Decimal(b)) => match b.to_f64() {
            Some(fb) => eval_binary_op(&Value::Float(*a), op, &Value::Float(fb)),
            None => Ok(None),
        },
        (Value::Integer(a), Value::Float(b)) => {
            eval_binary_op(&Value::Float(*a as f64), op, &Value::Float(*b))
        }
        (Value::Float(a), Value::Integer(b)) => {
            eval_binary_op(&Value::Float(*a), op, &Value::Float(*b as f64))
        }
        (Value::Bool(a), Value::Bool(b)) => Ok(match op {
            And => Some(Value::Bool(*a && *b)),
            Or => Some(Value::Bool(*a || *b)),
            Eq => Some(Value::Bool(a == b)),
            NotEq => Some(Value::Bool(a != b)),
            _ => None,
        }),
        (Value::String(a), Value::String(b)) => Ok(match op {
            StringConcat => Some(Value::String(format!("{a}{b}"))),
            Eq => Some(Value::Bool(a == b)),
            NotEq => Some(Value::Bool(a != b)),
            _ => None,
        }),
        (Value::DateTime(dt), Value::Integer(m)) => Ok(match op {
            Plus => dt
                .micros
                .checked_add(*m)
                .map(|r| Value::DateTime(nodedb_types::datetime::NdbDateTime::from_micros(r))),
            Minus => dt
                .micros
                .checked_sub(*m)
                .map(|r| Value::DateTime(nodedb_types::datetime::NdbDateTime::from_micros(r))),
            _ => None,
        }),
        (Value::NaiveDateTime(dt), Value::Integer(m)) => {
            Ok(match op {
                Plus => dt.micros.checked_add(*m).map(|r| {
                    Value::NaiveDateTime(nodedb_types::datetime::NdbDateTime::from_micros(r))
                }),
                Minus => dt.micros.checked_sub(*m).map(|r| {
                    Value::NaiveDateTime(nodedb_types::datetime::NdbDateTime::from_micros(r))
                }),
                _ => None,
            })
        }
        (Value::DateTime(dt), Value::Duration(d)) => Ok(match op {
            Plus => dt
                .micros
                .checked_add(d.micros)
                .map(|r| Value::DateTime(nodedb_types::datetime::NdbDateTime::from_micros(r))),
            Minus => dt
                .micros
                .checked_sub(d.micros)
                .map(|r| Value::DateTime(nodedb_types::datetime::NdbDateTime::from_micros(r))),
            _ => None,
        }),
        (Value::NaiveDateTime(dt), Value::Duration(d)) => {
            Ok(match op {
                Plus => dt.micros.checked_add(d.micros).map(|r| {
                    Value::NaiveDateTime(nodedb_types::datetime::NdbDateTime::from_micros(r))
                }),
                Minus => dt.micros.checked_sub(d.micros).map(|r| {
                    Value::NaiveDateTime(nodedb_types::datetime::NdbDateTime::from_micros(r))
                }),
                _ => None,
            })
        }
        (Value::Integer(m), Value::DateTime(dt)) if matches!(op, Plus) => Ok(dt
            .micros
            .checked_add(*m)
            .map(|r| Value::DateTime(nodedb_types::datetime::NdbDateTime::from_micros(r)))),
        (Value::Integer(m), Value::NaiveDateTime(dt)) if matches!(op, Plus) => Ok(dt
            .micros
            .checked_add(*m)
            .map(|r| Value::NaiveDateTime(nodedb_types::datetime::NdbDateTime::from_micros(r)))),
        (Value::Duration(d), Value::DateTime(dt)) if matches!(op, Plus) => Ok(dt
            .micros
            .checked_add(d.micros)
            .map(|r| Value::DateTime(nodedb_types::datetime::NdbDateTime::from_micros(r)))),
        (Value::Duration(d), Value::NaiveDateTime(dt)) if matches!(op, Plus) => Ok(dt
            .micros
            .checked_add(d.micros)
            .map(|r| Value::NaiveDateTime(nodedb_types::datetime::NdbDateTime::from_micros(r)))),
        (Value::DateTime(a), Value::DateTime(b))
        | (Value::NaiveDateTime(a), Value::NaiveDateTime(b))
            if matches!(op, Minus) =>
        {
            Ok(a.micros
                .checked_sub(b.micros)
                .map(|d| Value::Duration(nodedb_types::NdbDuration::from_micros(d))))
        }
        _ => Ok(None),
    }
}
