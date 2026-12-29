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
        "trim" => eval_trim("trim", args),
        "btrim" => eval_trim("btrim", args),
        "ltrim" => eval_trim("ltrim", args),
        "rtrim" => eval_trim("rtrim", args),
        "length" => eval_char_length("length", args),
        "char_length" => eval_char_length("char_length", args),
        "character_length" => eval_char_length("character_length", args),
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

fn eval_trim(function: &'static str, args: &[Value]) -> Result<Value, EvalError> {
    let Some(s) = req_text_arg(args, 0, function)? else {
        return Ok(Value::Null);
    };
    let trimmed = if args.len() >= 2 {
        let Some(chars) = req_text_arg(args, 1, function)? else {
            return Ok(Value::Null);
        };
        match function {
            "ltrim" => s.trim_start_matches(|c| chars.contains(c)),
            "rtrim" => s.trim_end_matches(|c| chars.contains(c)),
            _ => s.trim_matches(|c| chars.contains(c)),
        }
    } else {
        match function {
            "ltrim" => s.trim_start(),
            "rtrim" => s.trim_end(),
            _ => s.trim(),
        }
    };
    Ok(Value::String(trimmed.to_string()))
}

fn eval_char_length(function: &'static str, args: &[Value]) -> Result<Value, EvalError> {
    req_text_arg(args, 0, function)
        .map(|opt| opt.map_or(Value::Null, |s| Value::Integer(s.chars().count() as i64)))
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
        Some(l)
    } else {
        None
    };
    // The window is `start .. start + len` in 1-based positions. The part of
    // it before the first character holds nothing, and still counts.
    let first = start.max(1);
    let skipped = usize::try_from(first - 1).unwrap_or(usize::MAX);
    let result: String = match len {
        Some(l) => {
            let taken = start.saturating_add(l).saturating_sub(first).max(0);
            s.chars()
                .skip(skipped)
                .take(usize::try_from(taken).unwrap_or(usize::MAX))
                .collect()
        }
        None => s.chars().skip(skipped).collect(),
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
    if from.is_empty() {
        return Ok(Value::String(s));
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn length_counts_unicode_scalar_values() {
        for func in ["length", "char_length", "character_length"] {
            for (input, expected) in [("", 0), ("abc", 3), ("é", 1), ("你好", 2), ("🦀", 1)] {
                let res = try_eval(func, &[Value::String(input.into())])
                    .expect("known function")
                    .expect("valid text");
                assert_eq!(res, Value::Integer(expected), "{func}({input:?})");
            }

            assert_eq!(
                try_eval(func, &[Value::Null])
                    .expect("known function")
                    .expect("null propagates"),
                Value::Null
            );

            assert_eq!(
                try_eval(func, &[Value::Integer(1)]).expect("known function"),
                Err(EvalError::ArgumentType {
                    function: func,
                    position: 1,
                    expected: "text",
                    got: "int",
                })
            );
        }
    }

    #[test]
    fn trim_variants_support_optional_characters_argument() {
        assert_eq!(
            try_eval("trim", &[Value::String("  hi  ".into())])
                .unwrap()
                .unwrap(),
            Value::String("hi".into())
        );
        assert_eq!(
            try_eval(
                "trim",
                &[Value::String("xyhixy".into()), Value::String("xy".into())]
            )
            .unwrap()
            .unwrap(),
            Value::String("hi".into())
        );
        assert_eq!(
            try_eval(
                "ltrim",
                &[Value::String("xxhi".into()), Value::String("x".into())]
            )
            .unwrap()
            .unwrap(),
            Value::String("hi".into())
        );
        assert_eq!(
            try_eval(
                "rtrim",
                &[Value::String("hixx".into()), Value::String("x".into())]
            )
            .unwrap()
            .unwrap(),
            Value::String("hi".into())
        );
        assert_eq!(
            try_eval(
                "btrim",
                &[Value::String("xyhiyx".into()), Value::String("xy".into())]
            )
            .unwrap()
            .unwrap(),
            Value::String("hi".into())
        );
        assert_eq!(
            try_eval("btrim", &[Value::String("  hi  ".into())])
                .unwrap()
                .unwrap(),
            Value::String("hi".into())
        );
        assert_eq!(
            try_eval("trim", &[Value::String("hi".into()), Value::Null])
                .unwrap()
                .unwrap(),
            Value::Null
        );
    }

    #[test]
    fn replace_with_empty_search_string_returns_input_unchanged() {
        assert_eq!(
            try_eval(
                "replace",
                &[
                    Value::String("aaa".into()),
                    Value::String(String::new()),
                    Value::String("b".into()),
                ]
            )
            .unwrap()
            .unwrap(),
            Value::String("aaa".into())
        );
        assert_eq!(
            try_eval(
                "replace",
                &[
                    Value::String(String::new()),
                    Value::String(String::new()),
                    Value::String("b".into()),
                ]
            )
            .unwrap()
            .unwrap(),
            Value::String(String::new())
        );
        assert_eq!(
            try_eval(
                "replace",
                &[
                    Value::String("aaa".into()),
                    Value::String("a".into()),
                    Value::String("b".into()),
                ]
            )
            .unwrap()
            .unwrap(),
            Value::String("bbb".into())
        );
    }
}
