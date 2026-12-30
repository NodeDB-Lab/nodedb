// SPDX-License-Identifier: Apache-2.0

//! Constant cast and binary-operator folding helpers split out of
//! `const_fold.rs`.

use nodedb_query::numeric_div::{numeric_div, numeric_rem};
use nodedb_types::NdbDuration;
use nodedb_types::datetime::NdbDateTime;

use super::const_fold::{FoldResult, eval_failure};
use super::fold_value::{ndb_to_sql_value, sql_to_ndb_value};
use crate::error::SqlError;
use crate::types::{BinaryOp, SqlValue};

/// PostgreSQL's message for a `bigint` result past the `i64` range.
pub(super) const BIGINT_OUT_OF_RANGE: &str = "bigint out of range";

/// PostgreSQL's message for a numeric result past the `Decimal` range.
const NUMERIC_OUT_OF_RANGE: &str = "value overflows numeric format";

pub(super) fn overflowed(detail: &str) -> SqlError {
    SqlError::ConstantOverflow {
        detail: detail.to_owned(),
    }
}

/// Fold a constant `CAST(inner AS to_type)`.
///
/// A cast to an integer, float, text, boolean or numeric type runs the
/// row-scope cast ([`nodedb_query::cast::eval_cast`]), so a folded cast and
/// a run-time cast give one answer and fail with one error.
pub(super) fn fold_cast(inner: SqlValue, to_type: &str) -> FoldResult {
    use nodedb_query::CastType;

    let upper = to_type.to_uppercase();
    // Strip any precision/scale suffix: "NUMERIC(5,1)" → "NUMERIC".
    let base = upper
        .split('(')
        .next()
        .map(str::trim)
        .unwrap_or(upper.as_str());

    match base {
        // REGCLASS needs the session catalog. Keep the cast intact for the
        // contextual catalog-fold pass rather than erasing it to a string.
        "REGCLASS" => Ok(None),
        _ => {
            let cast_type = if base == "BPCHAR" {
                Some(CastType::String)
            } else {
                CastType::from_type_name(to_type)
            };
            match cast_type {
                Some(
                    cast_type @ (CastType::Int
                    | CastType::Int2
                    | CastType::Int4
                    | CastType::Float
                    | CastType::String
                    | CastType::Bool
                    | CastType::Decimal(_)
                    | CastType::Duration
                    | CastType::Uuid
                    | CastType::Timestamp
                    | CastType::Timestamptz
                    | CastType::Json
                    | CastType::Jsonb
                    | CastType::Date),
                ) => match nodedb_query::cast::eval_cast(&sql_to_ndb_value(inner), &cast_type) {
                    Ok(value) => Ok(Some(ndb_to_sql_value(value))),
                    Err(e) => eval_failure(e),
                },
                _ => Ok(None),
            }
        }
    }
}

/// Whether a value is a zero divisor. Applied before any `checked_div` /
/// `checked_rem`, which return `None` for a zero divisor and for genuine
/// overflow alike — folding those together is what let a division by zero
/// pass as "not foldable".
fn is_zero(v: &SqlValue) -> bool {
    match v {
        SqlValue::Int(0) => true,
        SqlValue::Float(f) => *f == 0.0,
        SqlValue::Decimal(d) => d.is_zero(),
        _ => false,
    }
}

pub(super) fn fold_binary(l: SqlValue, op: BinaryOp, r: SqlValue) -> FoldResult {
    if super::predicate_fold::is_predicate_op(op) {
        return super::predicate_fold::fold_by_evaluator(l, op, r);
    }
    if matches!(op, BinaryOp::Div | BinaryOp::Mod) && is_zero(&r) {
        return Err(SqlError::DivisionByZero);
    }
    Ok(Some(match (l, op, r) {
        // Int × Int arithmetic.
        (SqlValue::Int(a), BinaryOp::Add, SqlValue::Int(b)) => SqlValue::Int(
            a.checked_add(b)
                .ok_or_else(|| overflowed(BIGINT_OUT_OF_RANGE))?,
        ),
        (SqlValue::Int(a), BinaryOp::Sub, SqlValue::Int(b)) => SqlValue::Int(
            a.checked_sub(b)
                .ok_or_else(|| overflowed(BIGINT_OUT_OF_RANGE))?,
        ),
        (SqlValue::Int(a), BinaryOp::Mul, SqlValue::Int(b)) => SqlValue::Int(
            a.checked_mul(b)
                .ok_or_else(|| overflowed(BIGINT_OUT_OF_RANGE))?,
        ),
        // Int division and modulo. The zero divisor is already refused above,
        // so `None` here is `i64::MIN / -1`, which overflows, and
        // `i64::MIN % -1`, whose remainder is 0.
        (SqlValue::Int(a), BinaryOp::Div, SqlValue::Int(b)) => SqlValue::Int(
            a.checked_div(b)
                .ok_or_else(|| overflowed(BIGINT_OUT_OF_RANGE))?,
        ),
        (SqlValue::Int(a), BinaryOp::Mod, SqlValue::Int(b)) => {
            SqlValue::Int(a.checked_rem(b).unwrap_or(0))
        }
        // Float × Float arithmetic.
        (SqlValue::Float(a), BinaryOp::Add, SqlValue::Float(b)) => SqlValue::Float(a + b),
        (SqlValue::Float(a), BinaryOp::Sub, SqlValue::Float(b)) => SqlValue::Float(a - b),
        (SqlValue::Float(a), BinaryOp::Mul, SqlValue::Float(b)) => SqlValue::Float(a * b),
        (SqlValue::Float(a), BinaryOp::Div, SqlValue::Float(b)) => SqlValue::Float(a / b),
        (SqlValue::Float(a), BinaryOp::Mod, SqlValue::Float(b)) => SqlValue::Float(a % b),
        // Decimal × Decimal arithmetic.
        (SqlValue::Decimal(a), BinaryOp::Add, SqlValue::Decimal(b)) => SqlValue::Decimal(
            a.checked_add(b)
                .ok_or_else(|| overflowed(NUMERIC_OUT_OF_RANGE))?,
        ),
        (SqlValue::Decimal(a), BinaryOp::Sub, SqlValue::Decimal(b)) => SqlValue::Decimal(
            a.checked_sub(b)
                .ok_or_else(|| overflowed(NUMERIC_OUT_OF_RANGE))?,
        ),
        (SqlValue::Decimal(a), BinaryOp::Mul, SqlValue::Decimal(b)) => SqlValue::Decimal(
            a.checked_mul(b)
                .ok_or_else(|| overflowed(NUMERIC_OUT_OF_RANGE))?,
        ),
        // Numeric division takes PostgreSQL's result scale.
        (SqlValue::Decimal(a), BinaryOp::Div, SqlValue::Decimal(b)) => {
            SqlValue::Decimal(numeric_div(a, b).ok_or_else(|| overflowed(NUMERIC_OUT_OF_RANGE))?)
        }
        (SqlValue::Decimal(a), BinaryOp::Mod, SqlValue::Decimal(b)) => {
            SqlValue::Decimal(numeric_rem(a, b).ok_or_else(|| overflowed(NUMERIC_OUT_OF_RANGE))?)
        }
        // Decimal × Int widening (Int promotes to Decimal).
        (SqlValue::Decimal(a), BinaryOp::Add, SqlValue::Int(b)) => SqlValue::Decimal(
            a.checked_add(rust_decimal::Decimal::from(b))
                .ok_or_else(|| overflowed(NUMERIC_OUT_OF_RANGE))?,
        ),
        (SqlValue::Int(a), BinaryOp::Add, SqlValue::Decimal(b)) => SqlValue::Decimal(
            rust_decimal::Decimal::from(a)
                .checked_add(b)
                .ok_or_else(|| overflowed(NUMERIC_OUT_OF_RANGE))?,
        ),
        (SqlValue::Decimal(a), BinaryOp::Sub, SqlValue::Int(b)) => SqlValue::Decimal(
            a.checked_sub(rust_decimal::Decimal::from(b))
                .ok_or_else(|| overflowed(NUMERIC_OUT_OF_RANGE))?,
        ),
        (SqlValue::Int(a), BinaryOp::Sub, SqlValue::Decimal(b)) => SqlValue::Decimal(
            rust_decimal::Decimal::from(a)
                .checked_sub(b)
                .ok_or_else(|| overflowed(NUMERIC_OUT_OF_RANGE))?,
        ),
        (SqlValue::Decimal(a), BinaryOp::Mul, SqlValue::Int(b)) => SqlValue::Decimal(
            a.checked_mul(rust_decimal::Decimal::from(b))
                .ok_or_else(|| overflowed(NUMERIC_OUT_OF_RANGE))?,
        ),
        (SqlValue::Int(a), BinaryOp::Mul, SqlValue::Decimal(b)) => SqlValue::Decimal(
            rust_decimal::Decimal::from(a)
                .checked_mul(b)
                .ok_or_else(|| overflowed(NUMERIC_OUT_OF_RANGE))?,
        ),
        (SqlValue::Decimal(a), BinaryOp::Div, SqlValue::Int(b)) => SqlValue::Decimal(
            numeric_div(a, rust_decimal::Decimal::from(b))
                .ok_or_else(|| overflowed(NUMERIC_OUT_OF_RANGE))?,
        ),
        (SqlValue::Int(a), BinaryOp::Div, SqlValue::Decimal(b)) => SqlValue::Decimal(
            numeric_div(rust_decimal::Decimal::from(a), b)
                .ok_or_else(|| overflowed(NUMERIC_OUT_OF_RANGE))?,
        ),
        (SqlValue::Decimal(a), BinaryOp::Mod, SqlValue::Int(b)) => SqlValue::Decimal(
            numeric_rem(a, rust_decimal::Decimal::from(b))
                .ok_or_else(|| overflowed(NUMERIC_OUT_OF_RANGE))?,
        ),
        (SqlValue::Int(a), BinaryOp::Mod, SqlValue::Decimal(b)) => SqlValue::Decimal(
            numeric_rem(rust_decimal::Decimal::from(a), b)
                .ok_or_else(|| overflowed(NUMERIC_OUT_OF_RANGE))?,
        ),
        // Timestamp / Timestamptz ± microsecond offset (Int or Duration).
        (SqlValue::Timestamp(dt), BinaryOp::Add, SqlValue::Int(m)) => {
            SqlValue::Timestamp(NdbDateTime::from_micros(
                dt.micros
                    .checked_add(m)
                    .ok_or_else(|| overflowed(BIGINT_OUT_OF_RANGE))?,
            ))
        }
        (SqlValue::Int(m), BinaryOp::Add, SqlValue::Timestamp(dt)) => {
            SqlValue::Timestamp(NdbDateTime::from_micros(
                dt.micros
                    .checked_add(m)
                    .ok_or_else(|| overflowed(BIGINT_OUT_OF_RANGE))?,
            ))
        }
        (SqlValue::Timestamp(dt), BinaryOp::Sub, SqlValue::Int(m)) => {
            SqlValue::Timestamp(NdbDateTime::from_micros(
                dt.micros
                    .checked_sub(m)
                    .ok_or_else(|| overflowed(BIGINT_OUT_OF_RANGE))?,
            ))
        }
        (SqlValue::Timestamptz(dt), BinaryOp::Add, SqlValue::Int(m)) => {
            SqlValue::Timestamptz(NdbDateTime::from_micros(
                dt.micros
                    .checked_add(m)
                    .ok_or_else(|| overflowed(BIGINT_OUT_OF_RANGE))?,
            ))
        }
        (SqlValue::Int(m), BinaryOp::Add, SqlValue::Timestamptz(dt)) => {
            SqlValue::Timestamptz(NdbDateTime::from_micros(
                dt.micros
                    .checked_add(m)
                    .ok_or_else(|| overflowed(BIGINT_OUT_OF_RANGE))?,
            ))
        }
        (SqlValue::Timestamptz(dt), BinaryOp::Sub, SqlValue::Int(m)) => {
            SqlValue::Timestamptz(NdbDateTime::from_micros(
                dt.micros
                    .checked_sub(m)
                    .ok_or_else(|| overflowed(BIGINT_OUT_OF_RANGE))?,
            ))
        }
        (SqlValue::Timestamp(dt), BinaryOp::Add, SqlValue::Duration(d)) => {
            SqlValue::Timestamp(NdbDateTime::from_micros(
                dt.micros
                    .checked_add(d.micros)
                    .ok_or_else(|| overflowed(BIGINT_OUT_OF_RANGE))?,
            ))
        }
        (SqlValue::Duration(d), BinaryOp::Add, SqlValue::Timestamp(dt)) => {
            SqlValue::Timestamp(NdbDateTime::from_micros(
                dt.micros
                    .checked_add(d.micros)
                    .ok_or_else(|| overflowed(BIGINT_OUT_OF_RANGE))?,
            ))
        }
        (SqlValue::Timestamp(dt), BinaryOp::Sub, SqlValue::Duration(d)) => {
            SqlValue::Timestamp(NdbDateTime::from_micros(
                dt.micros
                    .checked_sub(d.micros)
                    .ok_or_else(|| overflowed(BIGINT_OUT_OF_RANGE))?,
            ))
        }
        (SqlValue::Timestamptz(dt), BinaryOp::Add, SqlValue::Duration(d)) => {
            SqlValue::Timestamptz(NdbDateTime::from_micros(
                dt.micros
                    .checked_add(d.micros)
                    .ok_or_else(|| overflowed(BIGINT_OUT_OF_RANGE))?,
            ))
        }
        (SqlValue::Duration(d), BinaryOp::Add, SqlValue::Timestamptz(dt)) => {
            SqlValue::Timestamptz(NdbDateTime::from_micros(
                dt.micros
                    .checked_add(d.micros)
                    .ok_or_else(|| overflowed(BIGINT_OUT_OF_RANGE))?,
            ))
        }
        (SqlValue::Timestamptz(dt), BinaryOp::Sub, SqlValue::Duration(d)) => {
            SqlValue::Timestamptz(NdbDateTime::from_micros(
                dt.micros
                    .checked_sub(d.micros)
                    .ok_or_else(|| overflowed(BIGINT_OUT_OF_RANGE))?,
            ))
        }
        (SqlValue::Timestamp(a), BinaryOp::Sub, SqlValue::Timestamp(b))
        | (SqlValue::Timestamptz(a), BinaryOp::Sub, SqlValue::Timestamptz(b)) => {
            SqlValue::Duration(NdbDuration::from_micros(
                a.micros
                    .checked_sub(b.micros)
                    .ok_or_else(|| overflowed(BIGINT_OUT_OF_RANGE))?,
            ))
        }
        // Duration ± Duration and Duration scaled by Int/Float/Decimal: run
        // through the row-scope evaluator so runtime and plan-time agree.
        (
            l @ SqlValue::Duration(_),
            op @ (BinaryOp::Add | BinaryOp::Sub),
            r @ SqlValue::Duration(_),
        )
        | (
            l @ SqlValue::Duration(_),
            op @ (BinaryOp::Mul | BinaryOp::Div),
            r @ (SqlValue::Int(_) | SqlValue::Float(_) | SqlValue::Decimal(_)),
        )
        | (
            l @ (SqlValue::Int(_) | SqlValue::Float(_) | SqlValue::Decimal(_)),
            op @ BinaryOp::Mul,
            r @ SqlValue::Duration(_),
        ) => return super::predicate_fold::fold_by_evaluator(l, op, r),
        // Any other pair: text beside a number, a mixed `||`, a NULL.
        (l, op, r) => return super::predicate_fold::fold_mixed_pair(l, op, r),
    }))
}
