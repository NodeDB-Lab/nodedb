// SPDX-License-Identifier: Apache-2.0

//! String scalar functions.

use super::shared::{req_int_arg, req_text_arg};
use crate::expr::EvalError;
use crate::scan_filter::like::{DEFAULT_LIKE_ESCAPE, sql_like_match_escaped};
use nodedb_types::Value;

pub(super) fn try_eval(name: &str, args: &[Value]) -> Option<Result<Value, EvalError>> {
    eval_inner(name, args)
}

fn eval_inner(name: &str, args: &[Value]) -> Option<Result<Value, EvalError>> {
    let r = match name {
        "upper" => req_text_arg(args, 0, "upper")
            .map(|opt| opt.map_or(Value::Null, |s| Value::String(s.to_uppercase()))),
        "lower" => req_text_arg(args, 0, "lower")
            .map(|opt| opt.map_or(Value::Null, |s| Value::String(s.to_lowercase()))),
        "trim" => req_text_arg(args, 0, "trim")
            .map(|opt| opt.map_or(Value::Null, |s| Value::String(s.trim().to_string()))),
        "ltrim" => req_text_arg(args, 0, "ltrim")
            .map(|opt| opt.map_or(Value::Null, |s| Value::String(s.trim_start().to_string()))),
        "rtrim" => req_text_arg(args, 0, "rtrim")
            .map(|opt| opt.map_or(Value::Null, |s| Value::String(s.trim_end().to_string()))),
        "length" => req_text_arg(args, 0, "length")
            .map(|opt| opt.map_or(Value::Null, |s| Value::Integer(s.len() as i64))),
        "char_length" => req_text_arg(args, 0, "char_length")
            .map(|opt| opt.map_or(Value::Null, |s| Value::Integer(s.len() as i64))),
        "character_length" => req_text_arg(args, 0, "character_length")
            .map(|opt| opt.map_or(Value::Null, |s| Value::Integer(s.len() as i64))),
        "substr" => eval_substr("substr", args),
        "substring" => eval_substr("substring", args),
        "concat" => eval_concat(args),
        "replace" => eval_replace(args),
        "reverse" => req_text_arg(args, 0, "reverse")
            .map(|opt| opt.map_or(Value::Null, |s| Value::String(s.chars().rev().collect()))),
        "like" => like(args, false),
        "ilike" => like(args, true),
        _ => return None,
    };
    Some(r)
}

fn eval_substr(function: &'static str, args: &[Value]) -> Result<Value, EvalError> {
    let Some(s) = req_text_arg(args, 0, function)? else {
        return Ok(Value::Null);
    };
    let Some(start) = req_int_arg(args, 1, function)? else {
        return Ok(Value::Null);
    };
    let len = if args.len() >= 3 {
        let Some(l) = req_int_arg(args, 2, function)? else {
            return Ok(Value::Null);
        };
        if l < 0 {
            return Err(EvalError::ArgumentValue {
                function,
                position: 3,
                reason: "negative substring length not allowed".into(),
            });
        }
        Some(l as usize)
    } else {
        None
    };
    let start_idx = usize::try_from(start).unwrap_or(0).saturating_sub(1);
    let result: String = match len {
        Some(l) => s.chars().skip(start_idx).take(l).collect(),
        None => s.chars().skip(start_idx).collect(),
    };
    Ok(Value::String(result))
}

fn eval_concat(args: &[Value]) -> Result<Value, EvalError> {
    let mut out = String::new();
    for (idx, val) in args.iter().enumerate() {
        match val {
            Value::Null => continue,
            Value::String(s) | Value::Uuid(s) | Value::Ulid(s) | Value::Regex(s) => {
                out.push_str(s);
            }
            other => {
                return Err(EvalError::ArgumentType {
                    function: "concat",
                    position: idx + 1,
                    expected: "text",
                    got: other.type_name(),
                });
            }
        }
    }
    Ok(Value::String(out))
}

fn eval_replace(args: &[Value]) -> Result<Value, EvalError> {
    let Some(s) = req_text_arg(args, 0, "replace")? else {
        return Ok(Value::Null);
    };
    let Some(from) = req_text_arg(args, 1, "replace")? else {
        return Ok(Value::Null);
    };
    let Some(to) = req_text_arg(args, 2, "replace")? else {
        return Ok(Value::Null);
    };
    Ok(Value::String(s.replace(&from, &to)))
}

/// `like(input, pattern[, escape])` / `ilike(...)`: SQL `LIKE` / `ILIKE`.
///
/// - A NULL input, pattern, or escape gives NULL.
/// - A non-text operand fails with [`EvalError::ArgumentType`].
/// - `escape` defaults to `\`. An empty escape disables escaping. An escape
///   longer than one character is invalid and gives NULL.
///
/// `NOT LIKE` is the negation of this call, so NULL stays NULL.
fn like(args: &[Value], case_insensitive: bool) -> Result<Value, EvalError> {
    let function = if case_insensitive { "ilike" } else { "like" };
    let Some(input) = req_text_arg(args, 0, function)? else {
        return Ok(Value::Null);
    };
    let Some(pattern) = req_text_arg(args, 1, function)? else {
        return Ok(Value::Null);
    };
    let escape = match args.get(2) {
        None => Some(DEFAULT_LIKE_ESCAPE),
        Some(_) => {
            let Some(text) = req_text_arg(args, 2, function)? else {
                return Ok(Value::Null);
            };
            let mut chars = text.chars();
            match (chars.next(), chars.next()) {
                (None, _) => None,
                (Some(c), None) => Some(c),
                (Some(_), Some(_)) => return Ok(Value::Null),
            }
        }
    };
    Ok(Value::Bool(sql_like_match_escaped(
        &input,
        &pattern,
        case_insensitive,
        escape,
    )))
}
