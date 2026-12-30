// SPDX-License-Identifier: Apache-2.0

//! Binary-operator evaluation on `Value` operands.

use std::cmp::Ordering;

use rust_decimal::Decimal;

use nodedb_types::datetime::NdbDateTime;
use nodedb_types::{NdbDuration, Value};

use crate::truth::{Truth, sql_cmp};
use crate::value_ops::{value_to_display_string, value_to_f64};

use super::eval::EvalError;
use super::out_of_range::OutOfRange;
use super::types::BinaryOp;

/// Coerce a `Value` to `Decimal` for exact numeric arithmetic: a `Decimal`
/// as is, an `Integer` exactly. Any other type is `None`. A `Float` operand
/// never reaches here: it makes the arithmetic float8.
fn value_to_decimal(v: &Value) -> Option<Decimal> {
    match v {
        Value::Decimal(d) => Some(*d),
        Value::Integer(i) => Some(Decimal::from(*i)),
        // A stored numeric arrives as its text.
        Value::String(s) => Decimal::from_str_exact(s.trim()).ok(),
        _ => None,
    }
}

/// Exact numeric `a op b`. A zero divisor for `/` or `%` is `22012`. A
/// result past the `Decimal` range is [`OutOfRange::Numeric`].
fn decimal_arith(a: Decimal, op: BinaryOp, b: Decimal) -> Result<Value, EvalError> {
    if matches!(op, BinaryOp::Div | BinaryOp::Mod) && b.is_zero() {
        return Err(EvalError::DivisionByZero);
    }
    let result = match op {
        BinaryOp::Add => a.checked_add(b),
        BinaryOp::Sub => a.checked_sub(b),
        BinaryOp::Mul => a.checked_mul(b),
        // PostgreSQL's numeric result scale.
        BinaryOp::Div => crate::numeric_div::numeric_div(a, b),
        // PostgreSQL's numeric mod: dividend sign, larger operand scale.
        BinaryOp::Mod => crate::numeric_div::numeric_rem(a, b),
        _ => return Ok(Value::Null),
    };
    result
        .map(Value::Decimal)
        .ok_or(EvalError::OutOfRange(OutOfRange::Numeric))
}

/// `bigint` `a op b` in checked `i64` arithmetic. `/` and `%` truncate
/// toward zero, and a zero divisor is `22012`. A result past the `i64` range,
/// `i64::MIN / -1` included, is [`OutOfRange::Bigint`]. `i64::MIN % -1` is
/// `0`, as in PostgreSQL.
fn integer_arith(a: i64, op: BinaryOp, b: i64) -> Result<Value, EvalError> {
    if matches!(op, BinaryOp::Div | BinaryOp::Mod) && b == 0 {
        return Err(EvalError::DivisionByZero);
    }
    let result = match op {
        BinaryOp::Add => a.checked_add(b),
        BinaryOp::Sub => a.checked_sub(b),
        BinaryOp::Mul => a.checked_mul(b),
        BinaryOp::Div => a.checked_div(b),
        // The only `checked_rem` overflow is `i64::MIN % -1`, whose
        // remainder is 0.
        BinaryOp::Mod => Some(a.checked_rem(b).unwrap_or(0)),
        _ => return Ok(Value::Null),
    };
    result
        .map(Value::Integer)
        .ok_or(EvalError::OutOfRange(OutOfRange::Bigint))
}

/// `f64` `a op b` with PostgreSQL's float8 range checks: an infinite result
/// from finite operands is [`OutOfRange::FloatOverflow`], and a zero product
/// or quotient of nonzero operands is [`OutOfRange::FloatUnderflow`].
fn float_arith(a: f64, op: BinaryOp, b: f64) -> Result<Value, EvalError> {
    if matches!(op, BinaryOp::Div | BinaryOp::Mod) && b == 0.0 {
        return Err(EvalError::DivisionByZero);
    }
    let result = match op {
        BinaryOp::Add => a + b,
        BinaryOp::Sub => a - b,
        BinaryOp::Mul => a * b,
        BinaryOp::Div => a / b,
        BinaryOp::Mod => a % b,
        _ => return Ok(Value::Null),
    };
    let overflowed = result.is_infinite() && a.is_finite() && b.is_finite();
    if overflowed && !matches!(op, BinaryOp::Mod) {
        return Err(EvalError::OutOfRange(OutOfRange::FloatOverflow));
    }
    let underflowed = result == 0.0
        && a != 0.0
        && match op {
            BinaryOp::Mul => b != 0.0,
            BinaryOp::Div => !b.is_infinite(),
            _ => false,
        };
    if underflowed {
        return Err(EvalError::OutOfRange(OutOfRange::FloatUnderflow));
    }
    Ok(Value::Float(result))
}

/// `left op right` for a comparison operator, in SQL three-valued logic.
///
/// Every operator derives from [`sql_cmp`]. A NULL operand or an incomparable
/// pair has no order, and the comparison is `Unknown` (`Value::Null`).
fn sql_compare(left: &Value, op: BinaryOp, right: &Value) -> Value {
    let Some(order) = sql_cmp(left, right) else {
        return Truth::Unknown.to_value();
    };
    let truth = Truth::from_bool(match op {
        BinaryOp::Eq => order == Ordering::Equal,
        BinaryOp::NotEq => order != Ordering::Equal,
        BinaryOp::Gt => order == Ordering::Greater,
        BinaryOp::GtEq => order != Ordering::Less,
        BinaryOp::Lt => order == Ordering::Less,
        BinaryOp::LtEq => order != Ordering::Greater,
        BinaryOp::Add
        | BinaryOp::Sub
        | BinaryOp::Mul
        | BinaryOp::Div
        | BinaryOp::Mod
        | BinaryOp::And
        | BinaryOp::Or
        | BinaryOp::Concat
        | BinaryOp::IsDistinctFrom
        | BinaryOp::IsNotDistinctFrom => return Truth::Unknown.to_value(),
    });
    truth.to_value()
}

/// `left IS DISTINCT FROM right`. It is never NULL.
///
/// Two NULLs are not distinct. A NULL and a value are distinct. Two values
/// are not distinct only when [`sql_cmp`] orders them `Equal`, so an
/// incomparable pair is distinct.
fn sql_is_distinct(left: &Value, right: &Value) -> bool {
    match (left.is_null(), right.is_null()) {
        (true, true) => false,
        (true, false) | (false, true) => true,
        (false, false) => sql_cmp(left, right) != Some(Ordering::Equal),
    }
}

/// SQL `AND`: Kleene strong three-valued conjunction.
fn sql_and(left: &Value, right: &Value) -> Value {
    Truth::from_truthy(left)
        .and(Truth::from_truthy(right))
        .to_value()
}

/// SQL `OR`: Kleene strong three-valued disjunction.
fn sql_or(left: &Value, right: &Value) -> Value {
    Truth::from_truthy(left)
        .or(Truth::from_truthy(right))
        .to_value()
}

/// `TIMESTAMP`/`TIMESTAMPTZ` ± microsecond offset (`Integer` or `Duration`),
/// `TIMESTAMP - TIMESTAMP` → `Duration`, `Duration ± Duration`, and
/// `Duration * /` numeric scaling. Returns `None` for non-temporal pairs.
fn datetime_arith(left: &Value, op: BinaryOp, right: &Value) -> Option<Result<Value, EvalError>> {
    use rust_decimal::prelude::ToPrimitive;
    let shift = |micros: i64, delta: i64, add: bool| -> Result<i64, EvalError> {
        let out = if add {
            micros.checked_add(delta)
        } else {
            micros.checked_sub(delta)
        };
        out.ok_or(EvalError::OutOfRange(OutOfRange::Bigint))
    };
    let scale_f64 = |micros: i64, factor: f64, mul: bool| -> Result<Value, EvalError> {
        if !mul && factor == 0.0 {
            return Err(EvalError::DivisionByZero);
        }
        let scaled = if mul {
            (micros as f64) * factor
        } else {
            (micros as f64) / factor
        };
        if !scaled.is_finite() {
            return Err(EvalError::OutOfRange(OutOfRange::Bigint));
        }
        let rounded = scaled.round();
        if rounded < i64::MIN as f64 || rounded >= 9_223_372_036_854_775_808.0 {
            return Err(EvalError::OutOfRange(OutOfRange::Bigint));
        }
        Ok(Value::Duration(NdbDuration::from_micros(rounded as i64)))
    };
    let scale_decimal = |micros: i64, factor: Decimal, mul: bool| -> Result<Value, EvalError> {
        if !mul && factor.is_zero() {
            return Err(EvalError::DivisionByZero);
        }
        let m = Decimal::from(micros);
        let scaled = if mul {
            m.checked_mul(factor)
        } else {
            m.checked_div(factor)
        };
        let rounded = scaled
            .map(|d| {
                d.round_dp_with_strategy(0, rust_decimal::RoundingStrategy::MidpointAwayFromZero)
            })
            .and_then(|d| d.to_i64())
            .ok_or(EvalError::OutOfRange(OutOfRange::Bigint))?;
        Ok(Value::Duration(NdbDuration::from_micros(rounded)))
    };
    let is_add = matches!(op, BinaryOp::Add);
    match (left, op, right) {
        (Value::DateTime(dt), BinaryOp::Add | BinaryOp::Sub, Value::Integer(m)) => {
            Some(shift(dt.micros, *m, is_add).map(|r| Value::DateTime(NdbDateTime::from_micros(r))))
        }
        (Value::NaiveDateTime(dt), BinaryOp::Add | BinaryOp::Sub, Value::Integer(m)) => Some(
            shift(dt.micros, *m, is_add).map(|r| Value::NaiveDateTime(NdbDateTime::from_micros(r))),
        ),
        (Value::DateTime(dt), BinaryOp::Add | BinaryOp::Sub, Value::Duration(d)) => Some(
            shift(dt.micros, d.micros, is_add)
                .map(|r| Value::DateTime(NdbDateTime::from_micros(r))),
        ),
        (Value::NaiveDateTime(dt), BinaryOp::Add | BinaryOp::Sub, Value::Duration(d)) => Some(
            shift(dt.micros, d.micros, is_add)
                .map(|r| Value::NaiveDateTime(NdbDateTime::from_micros(r))),
        ),
        (Value::Integer(m), BinaryOp::Add, Value::DateTime(dt)) => {
            Some(shift(dt.micros, *m, true).map(|r| Value::DateTime(NdbDateTime::from_micros(r))))
        }
        (Value::Integer(m), BinaryOp::Add, Value::NaiveDateTime(dt)) => Some(
            shift(dt.micros, *m, true).map(|r| Value::NaiveDateTime(NdbDateTime::from_micros(r))),
        ),
        (Value::Duration(d), BinaryOp::Add, Value::DateTime(dt)) => Some(
            shift(dt.micros, d.micros, true).map(|r| Value::DateTime(NdbDateTime::from_micros(r))),
        ),
        (Value::Duration(d), BinaryOp::Add, Value::NaiveDateTime(dt)) => Some(
            shift(dt.micros, d.micros, true)
                .map(|r| Value::NaiveDateTime(NdbDateTime::from_micros(r))),
        ),
        (Value::DateTime(a), BinaryOp::Sub, Value::DateTime(b))
        | (Value::DateTime(a), BinaryOp::Sub, Value::NaiveDateTime(b))
        | (Value::NaiveDateTime(a), BinaryOp::Sub, Value::DateTime(b))
        | (Value::NaiveDateTime(a), BinaryOp::Sub, Value::NaiveDateTime(b)) => Some(
            a.micros
                .checked_sub(b.micros)
                .map(|d| Value::Duration(NdbDuration::from_micros(d)))
                .ok_or(EvalError::OutOfRange(OutOfRange::Bigint)),
        ),
        (Value::Duration(a), BinaryOp::Add | BinaryOp::Sub, Value::Duration(b)) => Some(
            shift(a.micros, b.micros, is_add).map(|r| Value::Duration(NdbDuration::from_micros(r))),
        ),
        (Value::Duration(d), BinaryOp::Mul, Value::Integer(n))
        | (Value::Integer(n), BinaryOp::Mul, Value::Duration(d)) => Some(
            d.micros
                .checked_mul(*n)
                .map(|r| Value::Duration(NdbDuration::from_micros(r)))
                .ok_or(EvalError::OutOfRange(OutOfRange::Bigint)),
        ),
        (Value::Duration(d), BinaryOp::Div, Value::Integer(n)) => Some(if *n == 0 {
            Err(EvalError::DivisionByZero)
        } else {
            d.micros
                .checked_div(*n)
                .map(|r| Value::Duration(NdbDuration::from_micros(r)))
                .ok_or(EvalError::OutOfRange(OutOfRange::Bigint))
        }),
        (Value::Duration(d), BinaryOp::Mul, Value::Float(f))
        | (Value::Float(f), BinaryOp::Mul, Value::Duration(d)) => {
            Some(scale_f64(d.micros, *f, true))
        }
        (Value::Duration(d), BinaryOp::Div, Value::Float(f)) => {
            Some(scale_f64(d.micros, *f, false))
        }
        (Value::Duration(d), BinaryOp::Mul, Value::Decimal(dec))
        | (Value::Decimal(dec), BinaryOp::Mul, Value::Duration(d)) => {
            Some(scale_decimal(d.micros, *dec, true))
        }
        (Value::Duration(d), BinaryOp::Div, Value::Decimal(dec)) => {
            Some(scale_decimal(d.micros, *dec, false))
        }
        _ => None,
    }
}

fn is_array(value: &Value) -> bool {
    matches!(value, Value::Array(_))
}

/// `left || right` where one side is an array. A NULL adds nothing, as
/// PostgreSQL reads an untyped NULL there as an array.
fn array_concat(left: &Value, right: &Value) -> Value {
    let mut joined = Vec::new();
    for side in [left, right] {
        match side {
            Value::Array(items) => joined.extend_from_slice(items),
            Value::Null => {}
            element => joined.push(element.clone()),
        }
    }
    Value::Array(joined)
}

/// `left op right` as the row-scope evaluator computes it. The plan-time
/// constant folder calls it too, so both give one answer.
pub fn eval_binary_op(left: &Value, op: BinaryOp, right: &Value) -> Result<Value, EvalError> {
    match op {
        // Arithmetic: a Decimal operand keeps exact numeric arithmetic, and a
        // Float operand makes it float8, as PostgreSQL casts numeric to
        // float8 for a mixed pair. Two integers are checked `i64`
        // arithmetic. The planner casts a `smallint` or `integer` result to
        // its width, which checks it there.
        BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod => {
            if let Some(res) = datetime_arith(left, op, right) {
                return res;
            }
            let any_decimal =
                matches!(left, Value::Decimal(_)) || matches!(right, Value::Decimal(_));
            let any_float = matches!(left, Value::Float(_)) || matches!(right, Value::Float(_));
            if any_decimal && !any_float {
                return match (value_to_decimal(left), value_to_decimal(right)) {
                    (Some(a), Some(b)) => decimal_arith(a, op, b),
                    _ => Ok(Value::Null),
                };
            }
            if let (Value::Integer(a), Value::Integer(b)) = (left, right) {
                return integer_arith(*a, op, *b);
            }
            match (value_to_f64(left, true), value_to_f64(right, true)) {
                (Some(a), Some(b)) => float_arith(a, op, b),
                _ => Ok(Value::Null),
            }
        }
        // `||` with an array joins two arrays, or adds one element.
        BinaryOp::Concat if is_array(left) || is_array(right) => Ok(array_concat(left, right)),
        // `||` on a NULL operand is NULL, as PostgreSQL's text/bytea concat.
        BinaryOp::Concat => {
            if left.is_null() || right.is_null() {
                return Ok(Value::Null);
            }
            if let (Value::Bytes(l), Value::Bytes(r)) = (left, right) {
                let mut out = Vec::with_capacity(l.len() + r.len());
                out.extend_from_slice(l);
                out.extend_from_slice(r);
                return Ok(Value::Bytes(out));
            }
            let ls = value_to_display_string(left);
            let rs = value_to_display_string(right);
            Ok(Value::String(format!("{ls}{rs}")))
        }
        BinaryOp::Eq
        | BinaryOp::NotEq
        | BinaryOp::Gt
        | BinaryOp::GtEq
        | BinaryOp::Lt
        | BinaryOp::LtEq => Ok(sql_compare(left, op, right)),
        BinaryOp::And => Ok(sql_and(left, right)),
        BinaryOp::Or => Ok(sql_or(left, right)),
        BinaryOp::IsDistinctFrom => Ok(Value::Bool(sql_is_distinct(left, right))),
        BinaryOp::IsNotDistinctFrom => Ok(Value::Bool(!sql_is_distinct(left, right))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dec(text: &str) -> Value {
        Value::Decimal(Decimal::from_str_exact(text).unwrap())
    }

    /// A numeric stored as text adds exactly to a numeric literal.
    #[test]
    fn a_numeric_stored_as_text_adds_to_a_decimal() {
        let sum = eval_binary_op(
            &Value::String("123456789012345678.90".into()),
            BinaryOp::Add,
            &dec("0.05"),
        );
        assert_eq!(sum.unwrap(), dec("123456789012345678.95"));
    }

    fn divide(left: Value, right: Value) -> Value {
        eval_binary_op(&left, BinaryOp::Div, &right).unwrap()
    }

    /// Numeric division takes PostgreSQL's result scale.
    #[test]
    fn decimal_division_takes_the_postgres_scale() {
        assert_eq!(
            divide(Value::Integer(2), dec("2.0")),
            dec("1.00000000000000000000")
        );
        assert_eq!(
            divide(Value::Integer(1), dec("3.0")),
            dec("0.33333333333333333333")
        );
        assert_eq!(
            divide(dec("10.5"), Value::Integer(2)),
            dec("5.2500000000000000")
        );
        let Value::Decimal(one) = divide(Value::Integer(2), dec("2.0")) else {
            panic!("a numeric quotient is a Decimal");
        };
        assert_eq!(one.to_string(), "1.00000000000000000000");
    }

    /// A float against a numeric is float8 arithmetic, in either order, as
    /// PostgreSQL casts the numeric to float8.
    #[test]
    fn float_with_decimal_is_float_arithmetic() {
        let ops = [
            (BinaryOp::Add, "0.25", 2.75),
            (BinaryOp::Sub, "0.25", 2.25),
            (BinaryOp::Mul, "0.25", 0.625),
            (BinaryOp::Div, "2", 1.25),
        ];
        for (op, right, want) in ops {
            assert_eq!(
                eval_binary_op(&Value::Float(2.5), op, &dec(right)).unwrap(),
                Value::Float(want),
                "{op:?}"
            );
        }
        assert_eq!(
            eval_binary_op(&dec("0.25"), BinaryOp::Sub, &Value::Float(2.5)).unwrap(),
            Value::Float(-2.25)
        );
        assert_eq!(
            eval_binary_op(&dec("5.5"), BinaryOp::Mod, &Value::Float(2.0)).unwrap(),
            Value::Float(1.5)
        );
        // A whole float8 result stays a float, as PostgreSQL's
        // `2.5::float8 * 2` is float8 5.
        assert_eq!(
            eval_binary_op(&dec("2.5"), BinaryOp::Mul, &Value::Float(2.0)).unwrap(),
            Value::Float(5.0)
        );
        assert_eq!(
            eval_binary_op(&Value::Float(2.5), BinaryOp::Mul, &Value::Integer(2)).unwrap(),
            Value::Float(5.0)
        );
    }

    /// Numeric modulo keeps the dividend's sign at the larger scale.
    #[test]
    fn decimal_modulo_takes_the_postgres_scale() {
        let Value::Decimal(r) =
            eval_binary_op(&Value::Integer(7), BinaryOp::Mod, &dec("2.00")).unwrap()
        else {
            panic!("a numeric remainder is a Decimal");
        };
        assert_eq!(r.to_string(), "1.00");
        let Value::Decimal(r) =
            eval_binary_op(&dec("-5.5"), BinaryOp::Mod, &Value::Integer(2)).unwrap()
        else {
            panic!("a numeric remainder is a Decimal");
        };
        assert_eq!(r.to_string(), "-1.5");
    }

    /// Integer division and modulo stay integer and truncate toward zero.
    #[test]
    fn integer_division_stays_integer() {
        assert_eq!(
            divide(Value::Integer(1), Value::Integer(3)),
            Value::Integer(0)
        );
        assert_eq!(
            divide(Value::Integer(-7), Value::Integer(2)),
            Value::Integer(-3)
        );
        assert_eq!(
            eval_binary_op(&Value::Integer(-7), BinaryOp::Mod, &Value::Integer(2)).unwrap(),
            Value::Integer(-1)
        );
        assert_eq!(
            eval_binary_op(
                &Value::Integer(i64::MIN),
                BinaryOp::Div,
                &Value::Integer(-1)
            ),
            Err(EvalError::OutOfRange(OutOfRange::Bigint))
        );
        assert_eq!(
            eval_binary_op(
                &Value::Integer(i64::MIN),
                BinaryOp::Mod,
                &Value::Integer(-1)
            ),
            Ok(Value::Integer(0))
        );
        assert!(matches!(
            eval_binary_op(&Value::Integer(1), BinaryOp::Div, &Value::Integer(0)),
            Err(EvalError::DivisionByZero)
        ));
    }

    /// `bigint` `+`, `-` and `*` are exact `i64` arithmetic. A result past
    /// the range is `22003` "bigint out of range".
    #[test]
    fn integer_arithmetic_is_checked() {
        let big = 9_007_199_254_740_993;
        assert_eq!(
            eval_binary_op(&Value::Integer(big), BinaryOp::Add, &Value::Integer(2)),
            Ok(Value::Integer(9_007_199_254_740_995))
        );
        assert_eq!(
            eval_binary_op(&Value::Integer(big), BinaryOp::Mul, &Value::Integer(1)),
            Ok(Value::Integer(big))
        );
        for (a, op, b) in [
            (i64::MAX, BinaryOp::Add, 1),
            (i64::MIN, BinaryOp::Sub, 1),
            (i64::MAX, BinaryOp::Mul, 2),
            (i64::MIN, BinaryOp::Mul, -1),
        ] {
            let err = eval_binary_op(&Value::Integer(a), op, &Value::Integer(b)).unwrap_err();
            assert_eq!(err, EvalError::OutOfRange(OutOfRange::Bigint), "{op:?}");
            assert_eq!(err.to_string(), "bigint out of range");
        }
    }

    /// A numeric result past the `Decimal` range is `22003`.
    #[test]
    fn decimal_overflow_is_out_of_range() {
        let err =
            eval_binary_op(&Value::Decimal(Decimal::MAX), BinaryOp::Add, &dec("1")).unwrap_err();
        assert_eq!(err, EvalError::OutOfRange(OutOfRange::Numeric));
        assert_eq!(err.to_string(), "value overflows numeric format");
    }

    /// float8 overflow and underflow are `22003`. A non-finite operand
    /// gives a non-finite result.
    #[test]
    fn float_range_checks_follow_postgres() {
        assert_eq!(
            eval_binary_op(&Value::Float(1e308), BinaryOp::Mul, &Value::Float(10.0)),
            Err(EvalError::OutOfRange(OutOfRange::FloatOverflow))
        );
        assert_eq!(
            eval_binary_op(&Value::Float(1e-308), BinaryOp::Mul, &Value::Float(1e-308)),
            Err(EvalError::OutOfRange(OutOfRange::FloatUnderflow))
        );
        assert_eq!(
            eval_binary_op(
                &Value::Float(f64::INFINITY),
                BinaryOp::Add,
                &Value::Float(1.5)
            ),
            Ok(Value::Float(f64::INFINITY))
        );
        assert!(matches!(
            eval_binary_op(
                &Value::Float(f64::INFINITY),
                BinaryOp::Sub,
                &Value::Float(f64::INFINITY)
            ),
            Ok(Value::Float(f)) if f.is_nan()
        ));
    }

    const COMPARISONS: [BinaryOp; 6] = [
        BinaryOp::Eq,
        BinaryOp::NotEq,
        BinaryOp::Gt,
        BinaryOp::GtEq,
        BinaryOp::Lt,
        BinaryOp::LtEq,
    ];

    fn binop(left: Value, op: BinaryOp, right: Value) -> Value {
        eval_binary_op(&left, op, &right).unwrap()
    }

    /// Every comparison with a NULL operand is NULL, on either side.
    #[test]
    fn comparison_with_null_is_null() {
        for op in COMPARISONS {
            assert_eq!(
                binop(Value::Integer(10), op, Value::Null),
                Value::Null,
                "{op:?}"
            );
            assert_eq!(
                binop(Value::Null, op, Value::Integer(10)),
                Value::Null,
                "{op:?}"
            );
            assert_eq!(binop(Value::Null, op, Value::Null), Value::Null, "{op:?}");
            assert_eq!(
                binop(Value::String(String::new()), op, Value::Null),
                Value::Null,
                "{op:?}"
            );
        }
    }

    /// Comparisons of two non-NULL values stay two-valued.
    #[test]
    fn comparison_without_null_is_boolean() {
        assert_eq!(
            binop(Value::Integer(10), BinaryOp::Gt, Value::Integer(6)),
            Value::Bool(true)
        );
        assert_eq!(
            binop(Value::Integer(5), BinaryOp::Gt, Value::Integer(6)),
            Value::Bool(false)
        );
        assert_eq!(
            binop(Value::Integer(5), BinaryOp::NotEq, Value::Float(5.0)),
            Value::Bool(false)
        );
        assert_eq!(
            binop(
                Value::String("b".into()),
                BinaryOp::Lt,
                Value::String("c".into())
            ),
            Value::Bool(true)
        );
    }

    /// SQL `AND`: false dominates, then NULL, then true.
    #[test]
    fn and_truth_table() {
        let (t, f, n) = (Value::Bool(true), Value::Bool(false), Value::Null);
        let cases = [
            (&t, &t, &t),
            (&t, &f, &f),
            (&t, &n, &n),
            (&f, &t, &f),
            (&f, &f, &f),
            (&f, &n, &f),
            (&n, &t, &n),
            (&n, &f, &f),
            (&n, &n, &n),
        ];
        for (l, r, want) in cases {
            assert_eq!(
                &binop(l.clone(), BinaryOp::And, r.clone()),
                want,
                "{l:?} AND {r:?}"
            );
        }
    }

    /// SQL `OR`: true dominates, then NULL, then false.
    #[test]
    fn or_truth_table() {
        let (t, f, n) = (Value::Bool(true), Value::Bool(false), Value::Null);
        let cases = [
            (&t, &t, &t),
            (&t, &f, &t),
            (&t, &n, &t),
            (&f, &t, &t),
            (&f, &f, &f),
            (&f, &n, &n),
            (&n, &t, &t),
            (&n, &f, &n),
            (&n, &n, &n),
        ];
        for (l, r, want) in cases {
            assert_eq!(
                &binop(l.clone(), BinaryOp::Or, r.clone()),
                want,
                "{l:?} OR {r:?}"
            );
        }
    }

    /// Arithmetic and `||` with a NULL operand are NULL.
    #[test]
    fn arithmetic_and_concat_with_null_are_null() {
        for op in [
            BinaryOp::Add,
            BinaryOp::Sub,
            BinaryOp::Mul,
            BinaryOp::Div,
            BinaryOp::Mod,
            BinaryOp::Concat,
        ] {
            assert_eq!(
                binop(Value::Integer(10), op, Value::Null),
                Value::Null,
                "{op:?}"
            );
            assert_eq!(binop(Value::Null, op, dec("1.5")), Value::Null, "{op:?}");
        }
        assert_eq!(
            binop(Value::String("a".into()), BinaryOp::Concat, Value::Null),
            Value::Null
        );
        assert_eq!(
            binop(
                Value::Bytes(vec![0xde, 0xad, 0xbe, 0xef]),
                BinaryOp::Concat,
                Value::Bytes(vec![0x01])
            ),
            Value::Bytes(vec![0xde, 0xad, 0xbe, 0xef, 0x01])
        );
        assert_eq!(
            binop(
                Value::Bytes(vec![0xde, 0xad]),
                BinaryOp::Concat,
                Value::Null
            ),
            Value::Null
        );
    }

    /// `IS DISTINCT FROM` treats NULL as a value and is never NULL.
    #[test]
    fn is_distinct_from_truth_table() {
        let (one, two, n) = (Value::Integer(1), Value::Integer(2), Value::Null);
        let cases = [
            (&one, &one, false),
            (&one, &two, true),
            (&one, &n, true),
            (&n, &one, true),
            (&n, &n, false),
        ];
        for (l, r, distinct) in cases {
            assert_eq!(
                binop(l.clone(), BinaryOp::IsDistinctFrom, r.clone()),
                Value::Bool(distinct),
                "{l:?} IS DISTINCT FROM {r:?}"
            );
            assert_eq!(
                binop(l.clone(), BinaryOp::IsNotDistinctFrom, r.clone()),
                Value::Bool(!distinct),
                "{l:?} IS NOT DISTINCT FROM {r:?}"
            );
        }
    }

    /// Two non-NULL operands compare as `=` and `<>` do, coercion included.
    #[test]
    fn is_distinct_from_follows_eq_on_values() {
        let pairs = [
            (Value::Integer(1), Value::Float(1.0)),
            (Value::Integer(1), dec("1.0")),
            (Value::String("a".into()), Value::String("a".into())),
            (Value::String("a".into()), Value::String("b".into())),
            (Value::Bool(true), Value::Bool(false)),
        ];
        for (l, r) in pairs {
            assert_eq!(
                binop(l.clone(), BinaryOp::IsNotDistinctFrom, r.clone()),
                binop(l.clone(), BinaryOp::Eq, r.clone()),
                "{l:?} vs {r:?}"
            );
            assert_eq!(
                binop(l.clone(), BinaryOp::IsDistinctFrom, r.clone()),
                binop(l.clone(), BinaryOp::NotEq, r.clone()),
                "{l:?} vs {r:?}"
            );
        }
        // An incomparable pair is distinct, while `=` is NULL.
        assert_eq!(
            binop(
                Value::Integer(1),
                BinaryOp::IsNotDistinctFrom,
                Value::String("1".into())
            ),
            Value::Bool(false)
        );
        assert_eq!(
            binop(
                Value::Integer(1),
                BinaryOp::IsDistinctFrom,
                Value::String("1".into())
            ),
            Value::Bool(true)
        );
    }

    /// An incomparable pair is NULL under every comparison operator and
    /// distinct under `IS DISTINCT FROM`.
    #[test]
    fn an_incomparable_pair_is_null_and_distinct() {
        let pairs = [
            (Value::String("abc".into()), Value::Integer(5)),
            (Value::Bool(true), Value::Integer(1)),
            (Value::Bool(true), Value::String("true".into())),
        ];
        for (l, r) in pairs {
            for op in COMPARISONS {
                assert_eq!(
                    binop(l.clone(), op, r.clone()),
                    Value::Null,
                    "{l:?} {op:?} {r:?}"
                );
                assert_eq!(
                    binop(r.clone(), op, l.clone()),
                    Value::Null,
                    "{r:?} {op:?} {l:?}"
                );
            }
            assert_eq!(
                binop(l.clone(), BinaryOp::IsDistinctFrom, r.clone()),
                Value::Bool(true)
            );
            assert_eq!(
                binop(l.clone(), BinaryOp::IsNotDistinctFrom, r.clone()),
                Value::Bool(false)
            );
        }
    }

    /// Two strings compare as text, and a numeric string against a number
    /// is incomparable (`Null`).
    #[test]
    fn strings_compare_as_text_and_read_as_numbers_against_numbers() {
        let s = |t: &str| Value::String(t.into());
        assert_eq!(binop(s("10"), BinaryOp::Gt, s("9")), Value::Bool(false));
        assert_eq!(binop(s("10"), BinaryOp::Gt, Value::Integer(9)), Value::Null);
        assert_eq!(binop(s("1.0"), BinaryOp::Eq, s("1")), Value::Bool(false));
        assert_eq!(
            binop(s("1.0"), BinaryOp::Eq, Value::Integer(1)),
            Value::Null
        );
    }

    #[test]
    fn datetime_interval_arithmetic() {
        let one_hour = 3_600_000_000_i64;
        let base = 1_700_000_000_000_000_i64;
        let dt = Value::DateTime(NdbDateTime::from_micros(base));
        let ndt = Value::NaiveDateTime(NdbDateTime::from_micros(base));
        let dur = Value::Duration(NdbDuration::from_micros(one_hour));

        assert_eq!(
            eval_binary_op(&dt, BinaryOp::Sub, &Value::Integer(one_hour)).unwrap(),
            Value::DateTime(NdbDateTime::from_micros(base - one_hour))
        );
        assert_eq!(
            eval_binary_op(&dt, BinaryOp::Add, &dur).unwrap(),
            Value::DateTime(NdbDateTime::from_micros(base + one_hour))
        );
        assert_eq!(
            eval_binary_op(&dur, BinaryOp::Add, &dt).unwrap(),
            Value::DateTime(NdbDateTime::from_micros(base + one_hour))
        );
        assert_eq!(
            eval_binary_op(&Value::Integer(one_hour), BinaryOp::Add, &ndt).unwrap(),
            Value::NaiveDateTime(NdbDateTime::from_micros(base + one_hour))
        );
        assert_eq!(
            eval_binary_op(&ndt, BinaryOp::Sub, &dur).unwrap(),
            Value::NaiveDateTime(NdbDateTime::from_micros(base - one_hour))
        );
        let later = Value::DateTime(NdbDateTime::from_micros(base + one_hour));
        assert_eq!(
            eval_binary_op(&later, BinaryOp::Sub, &dt).unwrap(),
            Value::Duration(NdbDuration::from_micros(one_hour))
        );
        assert_eq!(
            eval_binary_op(&Value::Null, BinaryOp::Sub, &dur).unwrap(),
            Value::Null
        );
        assert_eq!(
            eval_binary_op(&dt, BinaryOp::Add, &Value::Null).unwrap(),
            Value::Null
        );
        assert_eq!(
            eval_binary_op(
                &Value::DateTime(NdbDateTime::from_micros(i64::MAX)),
                BinaryOp::Add,
                &Value::Integer(1)
            ),
            Err(EvalError::OutOfRange(OutOfRange::Bigint))
        );
        assert_eq!(
            eval_binary_op(
                &Value::DateTime(NdbDateTime::from_micros(i64::MIN)),
                BinaryOp::Sub,
                &Value::Integer(1)
            ),
            Err(EvalError::OutOfRange(OutOfRange::Bigint))
        );
    }

    #[test]
    fn duration_arithmetic_add_sub_mul_div() {
        let one_hour = 3_600_000_000_i64;
        let h1 = Value::Duration(NdbDuration::from_micros(one_hour));
        let h2 = Value::Duration(NdbDuration::from_micros(2 * one_hour));
        let h3 = Value::Duration(NdbDuration::from_micros(3 * one_hour));
        let half = Value::Duration(NdbDuration::from_micros(one_hour / 2));

        assert_eq!(eval_binary_op(&h1, BinaryOp::Add, &h2), Ok(h3.clone()));
        assert_eq!(eval_binary_op(&h3, BinaryOp::Sub, &h1), Ok(h2.clone()));
        assert_eq!(
            eval_binary_op(&h1, BinaryOp::Mul, &Value::Integer(2)),
            Ok(h2.clone())
        );
        assert_eq!(
            eval_binary_op(&Value::Integer(3), BinaryOp::Mul, &h1),
            Ok(h3)
        );
        assert_eq!(
            eval_binary_op(&h2, BinaryOp::Div, &Value::Integer(2)),
            Ok(h1.clone())
        );
        assert_eq!(
            eval_binary_op(&h1, BinaryOp::Mul, &Value::Float(0.5)),
            Ok(half.clone())
        );
        assert_eq!(
            eval_binary_op(&h1, BinaryOp::Div, &Value::Float(2.0)),
            Ok(half.clone())
        );
        assert_eq!(
            eval_binary_op(&h1, BinaryOp::Mul, &dec("0.5")),
            Ok(half.clone())
        );
        assert_eq!(
            eval_binary_op(&dec("2"), BinaryOp::Mul, &h1),
            Ok(h2.clone())
        );
        assert_eq!(eval_binary_op(&h1, BinaryOp::Div, &dec("2")), Ok(half));
        assert_eq!(
            eval_binary_op(&h1, BinaryOp::Div, &Value::Integer(0)),
            Err(EvalError::DivisionByZero)
        );
        assert_eq!(
            eval_binary_op(&h1, BinaryOp::Div, &Value::Float(0.0)),
            Err(EvalError::DivisionByZero)
        );
        assert_eq!(
            eval_binary_op(&h1, BinaryOp::Div, &dec("0")),
            Err(EvalError::DivisionByZero)
        );
        assert_eq!(
            eval_binary_op(
                &Value::Duration(NdbDuration::from_micros(i64::MAX)),
                BinaryOp::Mul,
                &Value::Integer(2)
            ),
            Err(EvalError::OutOfRange(OutOfRange::Bigint))
        );
    }
}
