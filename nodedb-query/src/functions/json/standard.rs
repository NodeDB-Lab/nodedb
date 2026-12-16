// SPDX-License-Identifier: Apache-2.0

//! SQL/JSON standard functions: JSON_VALUE, JSON_QUERY, JSON_EXISTS.

use std::borrow::Cow;

use nodedb_types::Value;

use super::path::{parse_jsonpath, walk_path};
use super::pg_ops::{coerce_json_string, value_to_text};
use crate::expr::EvalError;

fn parse_standard_target<'a>(
    target: &'a Value,
    function: &'static str,
) -> Result<Option<Cow<'a, Value>>, EvalError> {
    match target {
        Value::Null => Ok(None),
        Value::Object(_) | Value::Array(_) => Ok(Some(Cow::Borrowed(target))),
        Value::String(_) => Ok(Some(coerce_json_string(target))),
        other => Err(EvalError::ArgumentType {
            function,
            position: 1,
            expected: "a JSON value",
            got: other.type_name(),
        }),
    }
}

fn require_path_str<'a>(
    path: &'a Value,
    function: &'static str,
) -> Result<Option<&'a str>, EvalError> {
    match path {
        Value::Null => Ok(None),
        Value::String(s) => Ok(Some(s.as_str())),
        other => Err(EvalError::ArgumentType {
            function,
            position: 2,
            expected: "text",
            got: other.type_name(),
        }),
    }
}

/// `JSON_VALUE(json, path)` — extract a scalar value at JSONPath. Returns text or Null.
pub(super) fn json_value(target: &Value, path: &Value) -> Result<Value, EvalError> {
    let Some(target) = parse_standard_target(target, "json_value")? else {
        return Ok(Value::Null);
    };
    let Some(path_str) = require_path_str(path, "json_value")? else {
        return Ok(Value::Null);
    };
    let Ok(steps) = parse_jsonpath(path_str) else {
        return Ok(Value::Null);
    };
    Ok(match walk_path(&target, &steps) {
        Some(v) => value_to_text(v.clone()),
        None => Value::Null,
    })
}

/// `JSON_QUERY(json, path)` — extract a subtree at JSONPath. Returns Json or Null.
pub(super) fn json_query(target: &Value, path: &Value) -> Result<Value, EvalError> {
    let Some(target) = parse_standard_target(target, "json_query")? else {
        return Ok(Value::Null);
    };
    let Some(path_str) = require_path_str(path, "json_query")? else {
        return Ok(Value::Null);
    };
    let Ok(steps) = parse_jsonpath(path_str) else {
        return Ok(Value::Null);
    };
    Ok(walk_path(&target, &steps).cloned().unwrap_or(Value::Null))
}

/// `JSON_EXISTS(json, path)` — returns true if path resolves to a non-null value.
pub(super) fn json_exists(target: &Value, path: &Value) -> Result<Value, EvalError> {
    let Some(target) = parse_standard_target(target, "json_exists")? else {
        return Ok(Value::Null);
    };
    let Some(path_str) = require_path_str(path, "json_exists")? else {
        return Ok(Value::Null);
    };
    let Ok(steps) = parse_jsonpath(path_str) else {
        return Ok(Value::Bool(false));
    };
    Ok(match walk_path(&target, &steps) {
        Some(Value::Null) | None => Value::Bool(false),
        Some(_) => Value::Bool(true),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn obj(pairs: &[(&str, Value)]) -> Value {
        Value::Object(
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.clone()))
                .collect::<HashMap<_, _>>(),
        )
    }

    fn arr(items: Vec<Value>) -> Value {
        Value::Array(items)
    }

    // ── json_value ─────────────────────────────────────────────────────────

    #[test]
    fn json_value_key() {
        let o = obj(&[("name", Value::String("alice".into()))]);
        assert_eq!(
            json_value(&o, &Value::String("$.name".into())).unwrap(),
            Value::String("alice".into())
        );
    }

    #[test]
    fn json_value_nested() {
        let inner = obj(&[("z", Value::Integer(42))]);
        let o = obj(&[("a", obj(&[("b", inner)]))]);
        assert_eq!(
            json_value(&o, &Value::String("$.a.b.z".into())).unwrap(),
            Value::String("42".into())
        );
    }

    #[test]
    fn json_value_array_index() {
        let o = obj(&[("arr", arr(vec![Value::Integer(10), Value::Integer(20)]))]);
        assert_eq!(
            json_value(&o, &Value::String("$.arr[1]".into())).unwrap(),
            Value::String("20".into())
        );
    }

    #[test]
    fn json_value_missing_returns_null() {
        let o = obj(&[]);
        assert_eq!(
            json_value(&o, &Value::String("$.missing".into())).unwrap(),
            Value::Null
        );
    }

    // ── json_query ─────────────────────────────────────────────────────────

    #[test]
    fn json_query_returns_subtree() {
        let inner = obj(&[("x", Value::Integer(1))]);
        let o = obj(&[("sub", inner.clone())]);
        assert_eq!(
            json_query(&o, &Value::String("$.sub".into())).unwrap(),
            inner
        );
    }

    #[test]
    fn json_query_missing_returns_null() {
        let o = obj(&[]);
        assert_eq!(
            json_query(&o, &Value::String("$.missing".into())).unwrap(),
            Value::Null
        );
    }

    #[test]
    fn json_query_array_element() {
        let a = arr(vec![
            Value::Integer(1),
            Value::Integer(2),
            Value::Integer(3),
        ]);
        let o = obj(&[("a", a)]);
        assert_eq!(
            json_query(&o, &Value::String("$.a[2]".into())).unwrap(),
            Value::Integer(3)
        );
    }

    // ── json_exists ────────────────────────────────────────────────────────

    #[test]
    fn json_exists_present() {
        let o = obj(&[("k", Value::Integer(1))]);
        assert_eq!(
            json_exists(&o, &Value::String("$.k".into())).unwrap(),
            Value::Bool(true)
        );
    }

    #[test]
    fn json_exists_missing() {
        let o = obj(&[]);
        assert_eq!(
            json_exists(&o, &Value::String("$.missing".into())).unwrap(),
            Value::Bool(false)
        );
    }

    #[test]
    fn json_exists_null_value_is_false() {
        let o = obj(&[("k", Value::Null)]);
        assert_eq!(
            json_exists(&o, &Value::String("$.k".into())).unwrap(),
            Value::Bool(false)
        );
    }

    // ── JSONPath error paths ───────────────────────────────────────────────

    #[test]
    fn json_value_malformed_path_returns_null() {
        let o = obj(&[]);
        assert_eq!(
            json_value(&o, &Value::String("$.[bad".into())).unwrap(),
            Value::Null
        );
    }

    #[test]
    fn json_query_recursive_descent_returns_null() {
        let o = obj(&[]);
        assert_eq!(
            json_query(&o, &Value::String("$..key".into())).unwrap(),
            Value::Null
        );
    }

    #[test]
    fn json_exists_filter_expr_returns_false() {
        let o = obj(&[]);
        assert_eq!(
            json_exists(&o, &Value::String("$.arr[?(@>5)]".into())).unwrap(),
            Value::Bool(false)
        );
    }

    #[test]
    fn json_value_formats_large_u64_and_object_as_text() {
        let doc = Value::String(r#"{"n":18446744073709551615,"obj":{"b":1}}"#.into());
        assert_eq!(
            json_value(&doc, &Value::String("$.n".into())).unwrap(),
            Value::String("18446744073709551615".into())
        );
        assert_eq!(
            json_value(&doc, &Value::String("$.obj".into())).unwrap(),
            Value::String(r#"{"b":1}"#.into())
        );
    }
}
