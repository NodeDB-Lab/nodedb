// SPDX-License-Identifier: Apache-2.0

//! Existing JSON manipulation scalar functions (json_extract, json_set, etc.)

use std::borrow::Cow;
use std::collections::HashMap;

use super::super::shared::req_text_arg;
use crate::expr::EvalError;
use nodedb_types::Value;

pub(super) fn try_eval(name: &str, args: &[Value]) -> Option<Result<Value, EvalError>> {
    match name {
        "json_extract" => Some(eval_json_extract("json_extract", args)),
        "json_get" => Some(eval_json_extract("json_get", args)),
        "json_set" => Some(eval_json_set(args)),
        "json_remove" => Some(eval_json_remove(args)),
        "json_keys" => Some(eval_json_object_parts(args, "json_keys", true)),
        "json_values" => Some(eval_json_object_parts(args, "json_values", false)),
        "json_length" => Some(eval_json_length("json_length", args)),
        "json_len" => Some(eval_json_length("json_len", args)),
        "json_type" => Some(Ok(eval_json_type(args))),
        "json_array" => Some(Ok(Value::Array(args.to_vec()))),
        "json_object" => Some(eval_json_object(args)),
        "json_contains" => Some(eval_json_contains(args)),
        "json_merge" => Some(eval_json_merge("json_merge", args)),
        "json_patch" => Some(eval_json_merge("json_patch", args)),
        _ => None,
    }
}

fn parse_json_container<'a>(
    v: &'a Value,
    function: &'static str,
    position: usize,
) -> Result<Option<Cow<'a, Value>>, EvalError> {
    match v {
        Value::Null => Ok(None),
        Value::Object(_) | Value::Array(_) => Ok(Some(Cow::Borrowed(v))),
        Value::String(s) => sonic_rs::from_str::<serde_json::Value>(s)
            .map(|parsed| Some(Cow::Owned(nodedb_types::conversion::json_to_value(parsed))))
            .map_err(|e| EvalError::ArgumentValue {
                function,
                position,
                reason: format!("invalid JSON: {e}"),
            }),
        other => Err(EvalError::ArgumentType {
            function,
            position,
            expected: "a JSON value",
            got: other.type_name(),
        }),
    }
}

fn parse_json_object(
    v: &Value,
    function: &'static str,
    position: usize,
) -> Result<Option<HashMap<String, Value>>, EvalError> {
    let Some(container) = parse_json_container(v, function, position)? else {
        return Ok(None);
    };
    match container.into_owned() {
        Value::Object(map) => Ok(Some(map)),
        other => Err(EvalError::ArgumentType {
            function,
            position,
            expected: "a JSON object",
            got: other.type_name(),
        }),
    }
}

fn eval_json_extract(function: &'static str, args: &[Value]) -> Result<Value, EvalError> {
    let doc = args.first().unwrap_or(&Value::Null);
    let Some(container) = parse_json_container(doc, function, 1)? else {
        return Ok(Value::Null);
    };
    let Some(path) = req_text_arg(args, 1, function)? else {
        return Ok(Value::Null);
    };
    let mut current = container.as_ref();
    for key in path.split('.') {
        current = match current {
            Value::Object(map) => map.get(key).unwrap_or(&Value::Null),
            Value::Array(arr) => key
                .parse::<usize>()
                .ok()
                .and_then(|i| arr.get(i))
                .unwrap_or(&Value::Null),
            _ => &Value::Null,
        };
    }
    Ok(current.clone())
}

fn eval_json_set(args: &[Value]) -> Result<Value, EvalError> {
    let doc = args.first().unwrap_or(&Value::Null);
    let Some(mut map) = parse_json_object(doc, "json_set", 1)? else {
        return Ok(Value::Null);
    };
    let Some(key) = req_text_arg(args, 1, "json_set")? else {
        return Ok(Value::Null);
    };
    let val = args.get(2).cloned().unwrap_or(Value::Null);
    map.insert(key, val);
    Ok(Value::Object(map))
}

fn eval_json_remove(args: &[Value]) -> Result<Value, EvalError> {
    let doc = args.first().unwrap_or(&Value::Null);
    let Some(mut map) = parse_json_object(doc, "json_remove", 1)? else {
        return Ok(Value::Null);
    };
    let Some(key) = req_text_arg(args, 1, "json_remove")? else {
        return Ok(Value::Null);
    };
    map.remove(&key);
    Ok(Value::Object(map))
}

fn eval_json_object_parts(
    args: &[Value],
    function: &'static str,
    keys_only: bool,
) -> Result<Value, EvalError> {
    let doc = args.first().unwrap_or(&Value::Null);
    let Some(map) = parse_json_object(doc, function, 1)? else {
        return Ok(Value::Null);
    };
    Ok(Value::Array(if keys_only {
        map.into_keys().map(Value::String).collect()
    } else {
        map.into_values().collect()
    }))
}

fn eval_json_length(function: &'static str, args: &[Value]) -> Result<Value, EvalError> {
    match args.first() {
        None | Some(Value::Null) => Ok(Value::Null),
        Some(Value::Object(map)) => Ok(Value::Integer(map.len() as i64)),
        Some(Value::Array(arr)) => Ok(Value::Integer(arr.len() as i64)),
        Some(Value::String(s)) => Ok(Value::Integer(s.len() as i64)),
        Some(other) => Err(EvalError::ArgumentType {
            function,
            position: 1,
            expected: "a JSON value",
            got: other.type_name(),
        }),
    }
}

fn eval_json_type(args: &[Value]) -> Value {
    let type_name = match args.first() {
        Some(Value::Null) | None => "null",
        Some(Value::Bool(_)) => "boolean",
        Some(Value::Integer(_) | Value::Float(_) | Value::Decimal(_)) => "number",
        Some(Value::String(_)) => "string",
        Some(Value::Array(_)) => "array",
        Some(Value::Object(_)) => "object",
        Some(_) => "string",
    };
    Value::String(type_name.into())
}

fn eval_json_object(args: &[Value]) -> Result<Value, EvalError> {
    if !args.len().is_multiple_of(2) {
        return Err(EvalError::ArgumentValue {
            function: "json_object",
            position: args.len(),
            reason: "requires an even number of key/value arguments".into(),
        });
    }
    let mut map = HashMap::new();
    let mut i = 0;
    while i + 1 < args.len() {
        let Some(key) = req_text_arg(args, i, "json_object")? else {
            return Err(EvalError::ArgumentValue {
                function: "json_object",
                position: i + 1,
                reason: "key must not be null".into(),
            });
        };
        map.insert(key, args[i + 1].clone());
        i += 2;
    }
    Ok(Value::Object(map))
}

fn eval_json_contains(args: &[Value]) -> Result<Value, EvalError> {
    let container = args.first().unwrap_or(&Value::Null);
    let Some(parsed) = parse_json_container(container, "json_contains", 1)? else {
        return Ok(Value::Null);
    };
    let needle = args.get(1).unwrap_or(&Value::Null);
    let result = match parsed.as_ref() {
        Value::Array(arr) => arr.contains(needle),
        Value::Object(map) => match needle {
            Value::Null => return Ok(Value::Null),
            Value::String(key) => map.contains_key(key),
            other => {
                return Err(EvalError::ArgumentType {
                    function: "json_contains",
                    position: 2,
                    expected: "text",
                    got: other.type_name(),
                });
            }
        },
        _ => false,
    };
    Ok(Value::Bool(result))
}

fn eval_json_merge(function: &'static str, args: &[Value]) -> Result<Value, EvalError> {
    let Some(mut base) = parse_json_object(args.first().unwrap_or(&Value::Null), function, 1)?
    else {
        return Ok(Value::Null);
    };
    let Some(overlay) = parse_json_object(args.get(1).unwrap_or(&Value::Null), function, 2)? else {
        return Ok(Value::Null);
    };
    for (k, v) in overlay {
        base.insert(k, v);
    }
    Ok(Value::Object(base))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(s: &str) -> Value {
        Value::String(s.into())
    }

    fn merged(name: &str, base: Value, overlay: Value) -> Value {
        try_eval(name, &[base, overlay])
            .expect("known function")
            .expect("eval ok")
    }

    fn keys(v: &Value) -> Vec<String> {
        let Value::Object(m) = v else {
            panic!("expected an object, got {v:?}");
        };
        let mut k: Vec<String> = m.keys().cloned().collect();
        k.sort();
        k
    }

    #[test]
    fn merge_and_patch_combine_two_json_texts() {
        for name in ["json_merge", "json_patch"] {
            let out = merged(name, text(r#"{"a": 1}"#), text(r#"{"b": 2}"#));
            assert_eq!(keys(&out), ["a", "b"], "{name}");
        }
    }

    #[test]
    fn overlay_wins_a_shared_key() {
        let Value::Object(m) = merged("json_merge", text(r#"{"a": 1}"#), text(r#"{"a": 2}"#))
        else {
            panic!("expected an object");
        };
        assert_eq!(m.get("a"), Some(&Value::Integer(2)));
    }

    #[test]
    fn a_null_argument_answers_null() {
        for name in ["json_merge", "json_patch"] {
            assert_eq!(merged(name, Value::Null, text(r#"{"b": 2}"#)), Value::Null);
            assert_eq!(merged(name, text(r#"{"a": 1}"#), Value::Null), Value::Null);
        }
    }
}
