// SPDX-License-Identifier: Apache-2.0

//! Window-function argument evaluation.
//!
//! A window function's argument is an arbitrary expression — `SUM(price * qty)`,
//! `LAG(10 / denom)`, `SUM(1)` — not merely a column reference. Every argument
//! is evaluated per row through the shared row evaluator, so a
//! division/modulo-by-zero inside an argument raises
//! `EvalError::DivisionByZero` (SQLSTATE `22012`) exactly as it does in a
//! projection or WHERE clause, and a non-column argument yields its computed
//! value rather than a NULL placeholder.

use nodedb_crs::CrsContext;
use nodedb_types::Value;

use super::spec::WindowFuncSpec;
use crate::expr::{EvalError, SqlExpr};

/// Evaluated values of one window-function argument, aligned to the caller's
/// partition `indices` (position `p` holds the value for row `indices[p]`).
///
/// `None` means the function was called without that argument — `COUNT(*)`,
/// `ROW_NUMBER()` — which is distinct from an argument that evaluated to NULL.
pub(super) type ArgValues = Option<Vec<Value>>;

/// Evaluate argument `idx` of `spec` once for every row in the partition.
///
/// Evaluating up front keeps each row's argument evaluated exactly once even
/// when the frame evaluator revisits rows, and gives every aggregate the same
/// values the frame bounds are computed against.
pub(super) fn eval_arg_values(
    rows: &[(String, Value)],
    indices: &[usize],
    spec: &WindowFuncSpec,
    idx: usize,
    crs: &CrsContext<'_>,
) -> Result<ArgValues, EvalError> {
    let Some(expr) = spec.args.get(idx) else {
        return Ok(None);
    };
    let values = indices
        .iter()
        .map(|&i| expr.eval(&rows[i].1, crs))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Some(values))
}

/// Value of argument `idx` at partition position `pos`, or NULL when the
/// function was called without that argument.
pub(super) fn arg_at(values: &ArgValues, pos: usize) -> Value {
    values
        .as_ref()
        .and_then(|v| v.get(pos).cloned())
        .unwrap_or(Value::Null)
}

/// Resolve a constant integer argument: the `LAG`/`LEAD` offset and the `NTILE`
/// bucket count. `None` for a NULL constant, whose result is NULL on every row.
///
/// The planner rejects a non-constant in these positions before the spec ever
/// reaches the evaluator, so `default` stands for an argument the caller
/// omitted (`LAG(x)` is offset 1).
pub(super) fn const_int_arg(spec: &WindowFuncSpec, idx: usize, default: i64) -> Option<i64> {
    match spec.args.get(idx) {
        Some(SqlExpr::Literal(Value::Null)) => None,
        Some(SqlExpr::Literal(Value::Integer(n))) => Some(*n),
        Some(SqlExpr::Literal(value)) => Some(value.as_f64().map_or(default, |n| n as i64)),
        _ => Some(default),
    }
}

/// The partition position `delta` rows after `pos`, or `None` outside the
/// partition of `len` rows. A negative `delta` counts back.
pub(super) fn position_at(pos: usize, delta: i64, len: usize) -> Option<usize> {
    let target = i64::try_from(pos).ok()?.checked_add(delta)?;
    usize::try_from(target).ok().filter(|target| *target < len)
}

/// The `NTILE` bucket count. `None` for NULL. A count below 1 is refused.
pub(super) fn ntile_count(spec: &WindowFuncSpec) -> Result<Option<usize>, EvalError> {
    match const_int_arg(spec, 0, 1) {
        None => Ok(None),
        Some(n) if n > 0 => Ok(Some(usize::try_from(n).unwrap_or(usize::MAX))),
        Some(_) => Err(EvalError::ArgumentValue {
            function: "ntile",
            position: 1,
            reason: "argument of ntile must be greater than zero".into(),
        }),
    }
}

/// Parse the 1-based position argument of `nth_value(expr, n)`.
///
/// Returns `Ok(None)` when the position literal is `NULL` (every row evaluates
/// to `NULL`), `Ok(Some(n))` for a positive integer position, and an `EvalError`
/// when the argument is missing, non-constant, non-integer, or `<= 0`.
pub(super) fn parse_nth_position(spec: &WindowFuncSpec) -> Result<Option<usize>, EvalError> {
    let Some(expr) = spec.args.get(1) else {
        return Err(EvalError::ArgumentValue {
            function: "nth_value",
            position: 2,
            reason: "missing position argument".into(),
        });
    };
    let SqlExpr::Literal(value) = expr else {
        return Err(EvalError::ArgumentValue {
            function: "nth_value",
            position: 2,
            reason: "position must be a constant integer".into(),
        });
    };
    match value {
        Value::Null => Ok(None),
        Value::Integer(n) => {
            if *n <= 0 {
                Err(EvalError::ArgumentValue {
                    function: "nth_value",
                    position: 2,
                    reason: "position must be greater than zero".into(),
                })
            } else {
                Ok(Some(usize::try_from(*n).unwrap_or(usize::MAX)))
            }
        }
        Value::Float(f) => {
            if !f.is_finite() || *f <= 0.0 || f.fract() != 0.0 {
                Err(EvalError::ArgumentValue {
                    function: "nth_value",
                    position: 2,
                    reason: "position must be a positive integer".into(),
                })
            } else if *f >= usize::MAX as f64 {
                Ok(Some(usize::MAX))
            } else {
                Ok(Some(*f as usize))
            }
        }
        Value::Decimal(d) => {
            if d.is_sign_negative() || d.is_zero() || !d.is_integer() {
                Err(EvalError::ArgumentValue {
                    function: "nth_value",
                    position: 2,
                    reason: "position must be a positive integer".into(),
                })
            } else {
                Ok(Some(
                    rust_decimal::prelude::ToPrimitive::to_usize(d).unwrap_or(usize::MAX),
                ))
            }
        }
        other => Err(EvalError::ArgumentType {
            function: "nth_value",
            position: 2,
            expected: "integer",
            got: other.type_name(),
        }),
    }
}

/// Resolve the constant `default` argument of `LAG`/`LEAD` — the value
/// returned when the offset falls outside the partition.
pub(super) fn const_default_arg(spec: &WindowFuncSpec, idx: usize) -> Value {
    spec.args
        .get(idx)
        .and_then(|e| match e {
            SqlExpr::Literal(v) => Some(v.clone()),
            _ => None,
        })
        .unwrap_or(Value::Null)
}
