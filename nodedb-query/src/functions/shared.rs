// SPDX-License-Identifier: Apache-2.0

//! Shared strict argument-extraction helpers used by function sub-modules.

use nodedb_types::Value;
use rust_decimal::prelude::ToPrimitive;

use crate::expr::EvalError;

/// Extract a required or optional text argument.
///
/// Missing or `NULL` returns `Ok(None)` so the caller can propagate `NULL`.
/// Non-`NULL` non-text values fail with [`EvalError::ArgumentType`].
pub(super) fn req_text_arg(
    args: &[Value],
    idx: usize,
    function: &'static str,
) -> Result<Option<String>, EvalError> {
    match args.get(idx) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s) | Value::Uuid(s) | Value::Ulid(s) | Value::Regex(s)) => {
            Ok(Some(s.clone()))
        }
        Some(other) => Err(EvalError::ArgumentType {
            function,
            position: idx + 1,
            expected: "text",
            got: other.type_name(),
        }),
    }
}

/// Extract an integer argument (`Value::Integer`).
///
/// Missing or `NULL` returns `Ok(None)`. Non-`NULL` non-integers fail with
/// [`EvalError::ArgumentType`].
pub(super) fn req_int_arg(
    args: &[Value],
    idx: usize,
    function: &'static str,
) -> Result<Option<i64>, EvalError> {
    match args.get(idx) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Integer(n)) => Ok(Some(*n)),
        Some(other) => Err(EvalError::ArgumentType {
            function,
            position: idx + 1,
            expected: "an integer",
            got: other.type_name(),
        }),
    }
}

/// Extract a numeric argument (`Integer`, `Float`, or `Decimal`) as `f64`.
///
/// Missing or `NULL` returns `Ok(None)`. Strings, booleans, and other
/// non-numeric values fail with [`EvalError::ArgumentType`].
pub(super) fn req_num_arg(
    args: &[Value],
    idx: usize,
    function: &'static str,
) -> Result<Option<f64>, EvalError> {
    match args.get(idx) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Integer(n)) => Ok(Some(*n as f64)),
        Some(Value::Float(f)) => Ok(Some(*f)),
        Some(Value::Decimal(d)) => Ok(Some(d.to_f64().unwrap_or(f64::NAN))),
        Some(other) => Err(EvalError::ArgumentType {
            function,
            position: idx + 1,
            expected: "a number",
            got: other.type_name(),
        }),
    }
}

/// Extract an array argument (`Value::Array`).
///
/// Missing or `NULL` returns `Ok(None)`. Non-`NULL` non-arrays fail with
/// [`EvalError::ArgumentType`].
pub(super) fn req_array_arg<'a>(
    args: &'a [Value],
    idx: usize,
    function: &'static str,
) -> Result<Option<&'a [Value]>, EvalError> {
    match args.get(idx) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Array(arr)) => Ok(Some(arr.as_slice())),
        Some(other) => Err(EvalError::ArgumentType {
            function,
            position: idx + 1,
            expected: "an array",
            got: other.type_name(),
        }),
    }
}

/// Check if the first arg is text matching a predicate; propagates `NULL`.
pub(super) fn bool_id_check(
    args: &[Value],
    function: &'static str,
    check: impl Fn(&str) -> bool,
) -> Result<Value, EvalError> {
    match req_text_arg(args, 0, function)? {
        Some(s) => Ok(Value::Bool(check(&s))),
        None => Ok(Value::Null),
    }
}
