// SPDX-License-Identifier: Apache-2.0

//! Math scalar functions, typed as PostgreSQL types them.
//!
//! - `abs` keeps its argument's type: `bigint`, `numeric` or `float8`.
//! - `ceil`, `floor`, `sign` and `round` are exact `numeric` over a
//!   decimal, and `float8` over an integer or a float. `round(x, n)` over an
//!   integer is `numeric`, as `round(numeric, int)` is the one overload.
//! - `power`, `sqrt`, `ln`, `log`, `log10`, `log2` and `exp` are `numeric`
//!   at PostgreSQL's result scale when an argument is a decimal and none is
//!   a float, else `float8`. `log(b, x)` is `numeric` over integers too, as
//!   `log(numeric, numeric)` is its one overload. An argument outside the
//!   function's domain fails with PostgreSQL's message.

use rust_decimal::prelude::ToPrimitive;
use rust_decimal::{Decimal, RoundingStrategy};

use super::super::shared::{req_int_arg, req_num_arg, req_text_arg};
use super::{float, numeric};
use crate::expr::{EvalError, OutOfRange};
use nodedb_types::Value;

/// Dispatch a math scalar function call.
///
/// Missing or `NULL` operands give `Ok(Value::Null)`. Non-numeric arguments fail
/// with `EvalError::ArgumentType`, `mod` with `22012` for a zero modulus,
/// `abs(i64::MIN)` with `22003`, and the transcendental functions on an argument
/// outside their domain.
pub(in crate::functions) fn try_eval(
    name: &str,
    args: &[Value],
) -> Option<Result<Value, EvalError>> {
    match name {
        "abs" => Some(match args.first() {
            None | Some(Value::Null) => Ok(Value::Null),
            Some(Value::Integer(i)) => i
                .checked_abs()
                .map(Value::Integer)
                .ok_or(EvalError::OutOfRange(OutOfRange::Bigint)),
            Some(Value::Decimal(d)) => Ok(Value::Decimal(d.abs())),
            Some(_) => req_num_arg(args, 0, "abs")
                .map(|opt| opt.map_or(Value::Null, |n| Value::Float(n.abs()))),
        }),
        "round" => Some(round(args)),
        "ceil" => Some(exact_or_float("ceil", args, Decimal::ceil, f64::ceil)),
        "ceiling" => Some(exact_or_float("ceiling", args, Decimal::ceil, f64::ceil)),
        "floor" => Some(exact_or_float("floor", args, Decimal::floor, f64::floor)),
        "sign" => Some(exact_or_float("sign", args, decimal_sign, float_sign)),
        "power" => Some(numeric_or_float(
            "power",
            args,
            2,
            false,
            |d| numeric::power(d[0], d[1]),
            |f| float::power(f[0], f[1]),
        )),
        "pow" => Some(numeric_or_float(
            "pow",
            args,
            2,
            false,
            |d| numeric::power(d[0], d[1]),
            |f| float::power(f[0], f[1]),
        )),
        "sqrt" => Some(numeric_or_float(
            "sqrt",
            args,
            1,
            false,
            |d| numeric::sqrt(d[0]),
            |f| float::sqrt(f[0]),
        )),
        // `mod(a, b)` is `a % b`: integer for integers, numeric for numerics,
        // and SQLSTATE 22012 for a zero modulus.
        "mod" => Some(eval_mod(args)),
        "ln" => Some(numeric_or_float(
            "ln",
            args,
            1,
            false,
            |d| numeric::ln(d[0]),
            |f| float::log_with(f[0], f64::ln),
        )),
        // `log(b, x)` is the base-`b` logarithm, `log(x)` the base-10 one.
        "log" if args.len() >= 2 => Some(numeric_or_float(
            "log",
            args,
            2,
            true,
            |d| numeric::log(d[0], d[1]),
            |f| float::log_base(f[0], f[1]),
        )),
        "log" => Some(numeric_or_float(
            "log",
            args,
            1,
            false,
            |d| numeric::log(Decimal::TEN, d[0]),
            |f| float::log_with(f[0], f64::log10),
        )),
        "log10" => Some(numeric_or_float(
            "log10",
            args,
            1,
            false,
            |d| numeric::log(Decimal::TEN, d[0]),
            |f| float::log_with(f[0], f64::log10),
        )),
        "log2" => Some(numeric_or_float(
            "log2",
            args,
            1,
            false,
            |d| numeric::log(Decimal::TWO, d[0]),
            |f| float::log_with(f[0], f64::log2),
        )),
        "exp" => Some(numeric_or_float(
            "exp",
            args,
            1,
            false,
            |d| numeric::exp(d[0]),
            |f| float::exp(f[0]),
        )),
        _ => None,
    }
}

fn eval_mod(args: &[Value]) -> Result<Value, EvalError> {
    if req_num_arg(args, 0, "mod")?.is_none() || req_num_arg(args, 1, "mod")?.is_none() {
        return Ok(Value::Null);
    }
    crate::expr::binary::eval_binary_op(&args[0], crate::expr::BinaryOp::Mod, &args[1])
}

/// The first `arity` arguments as decimals, when the call computes as
/// `numeric`: no argument is a float, and every one is a decimal or an
/// integer, at least one a decimal unless `integers_are_numeric`. `None`
/// otherwise.
fn decimal_args(args: &[Value], arity: usize, integers_are_numeric: bool) -> Option<Vec<Decimal>> {
    let picked = args.get(..arity)?;
    let any_decimal = picked.iter().any(|v| matches!(v, Value::Decimal(_)));
    if !any_decimal && !integers_are_numeric {
        return None;
    }
    picked
        .iter()
        .map(|v| match v {
            Value::Decimal(d) => Some(*d),
            Value::Integer(i) => Some(Decimal::from(*i)),
            _ => None,
        })
        .collect()
}

/// `numeric(args)` when the call computes as `numeric`, else
/// `float(args)` over the arguments read as floats. A missing or `NULL`
/// argument is `NULL`; non-numeric arguments fail with [`EvalError::ArgumentType`].
fn numeric_or_float(
    function: &'static str,
    args: &[Value],
    arity: usize,
    integers_are_numeric: bool,
    numeric: impl Fn(&[Decimal]) -> Result<Decimal, EvalError>,
    float: impl Fn(&[f64]) -> Result<f64, EvalError>,
) -> Result<Value, EvalError> {
    if let Some(decimals) = decimal_args(args, arity, integers_are_numeric) {
        return numeric(&decimals).map(Value::Decimal);
    }
    let mut floats = Vec::with_capacity(arity);
    for i in 0..arity {
        match req_num_arg(args, i, function)? {
            Some(f) => floats.push(f),
            None => return Ok(Value::Null),
        }
    }
    float(&floats).map(Value::Float)
}

/// `exact(d)` over a decimal argument, `float(n)` as `float8` over any other
/// numeric one.
fn exact_or_float(
    function: &'static str,
    args: &[Value],
    exact: fn(&Decimal) -> Decimal,
    float: fn(f64) -> f64,
) -> Result<Value, EvalError> {
    match args.first() {
        Some(Value::Decimal(d)) => Ok(Value::Decimal(exact(d))),
        _ => req_num_arg(args, 0, function)
            .map(|opt| opt.map_or(Value::Null, |n| Value::Float(float(n)))),
    }
}

/// PostgreSQL's numeric `sign`: `-1`, `0` or `1`.
fn decimal_sign(d: &Decimal) -> Decimal {
    if d.is_zero() {
        Decimal::ZERO
    } else if d.is_sign_negative() {
        Decimal::NEGATIVE_ONE
    } else {
        Decimal::ONE
    }
}

/// PostgreSQL's float8 `sign`: `NaN` stays `NaN`, `1` above zero, `-1` below, else `0`.
fn float_sign(n: f64) -> f64 {
    if n.is_nan() {
        f64::NAN
    } else if n > 0.0 {
        1.0
    } else if n < 0.0 {
        -1.0
    } else {
        0.0
    }
}

/// `round(x [, n [, mode]])`. A decimal, or an integer with `n` given,
/// rounds exactly as `numeric`, a tie away from zero. A float, or an
/// integer alone, rounds as `float8`, a tie to even (`rint`). An explicit
/// `mode` names the tie rule.
fn round(args: &[Value]) -> Result<Value, EvalError> {
    let Some(num) = req_num_arg(args, 0, "round")? else {
        return Ok(Value::Null);
    };
    let places = if args.len() >= 2 {
        let Some(p) = req_int_arg(args, 1, "round")? else {
            return Ok(Value::Null);
        };
        Some(p)
    } else {
        None
    };
    let decimals = places.unwrap_or(0).clamp(0, i64::from(Decimal::MAX_SCALE)) as u32;
    // A negative place count rounds to tens, hundreds and so on.
    let tens = places
        .filter(|p| *p < 0)
        .map(|p| p.unsigned_abs().min(64) as u32);
    let explicit_strategy = if args.len() >= 3 {
        let Some(m) = req_text_arg(args, 2, "round")? else {
            return Ok(Value::Null);
        };
        let parsed = match m.to_uppercase().as_str() {
            "HALF_UP" => RoundingStrategy::MidpointAwayFromZero,
            "HALF_DOWN" => RoundingStrategy::MidpointTowardZero,
            "TRUNCATE" | "TRUNC" => RoundingStrategy::ToZero,
            "CEILING" | "CEIL" => RoundingStrategy::ToPositiveInfinity,
            "FLOOR" => RoundingStrategy::ToNegativeInfinity,
            "HALF_EVEN" => RoundingStrategy::MidpointNearestEven,
            _ => {
                return Err(EvalError::ArgumentValue {
                    function: "round",
                    position: 3,
                    reason: format!("invalid rounding mode '{m}'"),
                });
            }
        };
        Some(parsed)
    } else {
        None
    };
    let exact = match args.first() {
        Some(Value::Decimal(d)) => Some(*d),
        Some(Value::Integer(i)) if places.is_some() => Some(Decimal::from(*i)),
        _ => None,
    };
    if let Some(d) = exact {
        let strategy = explicit_strategy.unwrap_or(RoundingStrategy::MidpointAwayFromZero);
        return match tens {
            Some(k) => round_to_tens(d, k, strategy).map(Value::Decimal),
            None => Ok(Value::Decimal(d.round_dp_with_strategy(decimals, strategy))),
        };
    }
    if !num.is_finite() || (places.is_none() && explicit_strategy.is_none()) {
        return Ok(Value::Float(num.round_ties_even()));
    }
    // Places or a mode round the float through its decimal expansion.
    let strategy = explicit_strategy.unwrap_or(RoundingStrategy::MidpointNearestEven);
    Ok(match Decimal::try_from(num).ok() {
        Some(d) => match tens {
            Some(k) => round_to_tens(d, k, strategy)?.to_f64(),
            None => d.round_dp_with_strategy(decimals, strategy).to_f64(),
        }
        .map_or(Value::Null, Value::Float),
        None => Value::Float(num),
    })
}

/// Whether `strategy` rounds `d` to zero when the unit is `10^k` and `10^k`
/// lies past the decimal range (`k` above 28). Then `|d| < 10^k`, so `d`
/// rounds to zero or to one unit away from it.
fn rounds_to_zero_past_range(d: Decimal, k: u32, strategy: RoundingStrategy) -> bool {
    if d.is_zero() {
        return true;
    }
    let positive = d.is_sign_positive();
    match strategy {
        RoundingStrategy::ToZero => true,
        RoundingStrategy::AwayFromZero => false,
        RoundingStrategy::ToPositiveInfinity => !positive,
        RoundingStrategy::ToNegativeInfinity => positive,
        // A midpoint strategy leaves zero unless `|d|` reaches half the unit.
        // Half of `10^29` is `5 * 10^28`, inside the range. Half of any larger
        // unit is past it.
        _ => {
            if k > 29 {
                return true;
            }
            let half = Decimal::from_i128_with_scale(5 * 10i128.pow(28), 0);
            let magnitude = d.abs();
            match magnitude.cmp(&half) {
                std::cmp::Ordering::Less => true,
                std::cmp::Ordering::Greater => false,
                std::cmp::Ordering::Equal => {
                    !matches!(strategy, RoundingStrategy::MidpointAwayFromZero)
                }
            }
        }
    }
}

/// Round `d` to a multiple of `10^k`. A multiple past the decimal range is
/// zero when `d` rounds to zero, and an out-of-range error when it rounds to
/// one unit away from zero.
fn round_to_tens(d: Decimal, k: u32, strategy: RoundingStrategy) -> Result<Decimal, EvalError> {
    if k > 28 {
        return if rounds_to_zero_past_range(d, k, strategy) {
            Ok(Decimal::ZERO)
        } else {
            Err(EvalError::OutOfRange(OutOfRange::Numeric))
        };
    }
    let unit = Decimal::from_i128_with_scale(10i128.pow(k), 0);
    d.checked_div(unit)
        .map(|q| q.round_dp_with_strategy(0, strategy))
        .and_then(|q| q.checked_mul(unit))
        .ok_or(EvalError::OutOfRange(OutOfRange::Numeric))
}

#[cfg(test)]
#[path = "dispatch_tests.rs"]
mod tests;
