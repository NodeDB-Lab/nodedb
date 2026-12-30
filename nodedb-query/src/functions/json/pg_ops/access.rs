// SPDX-License-Identifier: Apache-2.0

//! PostgreSQL JSON field/path extraction operators (`->`, `->>`, `#>`, `#>>`)
//! and shared JSON target coercion helpers.

use std::borrow::Cow;

use crate::expr::EvalError;
use nodedb_types::Value;

/// Parse valid JSON text into a structured `Value`, borrowing non-JSON values unchanged.
pub(in crate::functions::json) fn coerce_json_string(v: &Value) -> Cow<'_, Value> {
    if let Value::String(s) = v
        && let Ok(parsed) = sonic_rs::from_str::<serde_json::Value>(s)
    {
        let ndb = nodedb_types::conversion::json_to_value(parsed);
        return Cow::Owned(ndb);
    }
    Cow::Borrowed(v)
}

pub(super) fn require_pg_target<'a>(
    v: &'a Value,
    function: &'static str,
) -> Result<Option<Cow<'a, Value>>, EvalError> {
    match v {
        Value::Null => Ok(None),
        Value::Object(_) | Value::Array(_) => Ok(Some(Cow::Borrowed(v))),
        // A JSON column stores the document `5` or `true` as that scalar. It
        // holds no key and no element.
        Value::Bool(_) | Value::Integer(_) | Value::Float(_) | Value::Decimal(_) => {
            Ok(Some(Cow::Borrowed(v)))
        }
        Value::String(_) => Ok(Some(coerce_json_string(v))),
        other => Err(EvalError::ArgumentType {
            function,
            position: 1,
            expected: "a JSON value",
            got: other.type_name(),
        }),
    }
}

/// `->`: get JSON field by key (object) or by integer index (array). Returns Json.
pub(in crate::functions::json) fn pg_json_get(
    target: &Value,
    key: &Value,
) -> Result<Value, EvalError> {
    let Some(target) = require_pg_target(target, "pg_json_get")? else {
        return Ok(Value::Null);
    };
    let target = target.as_ref();
    if matches!(key, Value::Null) {
        return Ok(Value::Null);
    }
    if !matches!(key, Value::String(_) | Value::Integer(_)) {
        return Err(EvalError::ArgumentType {
            function: "pg_json_get",
            position: 2,
            expected: "text or integer",
            got: key.type_name(),
        });
    }
    Ok(match (target, key) {
        (Value::Object(map), Value::String(k)) => {
            map.get(k.as_str()).cloned().unwrap_or(Value::Null)
        }
        (Value::Array(arr), Value::Integer(i)) => {
            let idx = if *i < 0 {
                arr.len().checked_sub(i.unsigned_abs() as usize)
            } else {
                Some(*i as usize)
            };
            idx.and_then(|i| arr.get(i)).cloned().unwrap_or(Value::Null)
        }
        (Value::Array(arr), Value::String(s)) => s
            .parse::<usize>()
            .ok()
            .and_then(|i| arr.get(i))
            .cloned()
            .unwrap_or(Value::Null),
        _ => Value::Null,
    })
}

/// `->>`: like `->` but returns the result as a String (text). Returns String.
pub(in crate::functions::json) fn pg_json_get_text(
    target: &Value,
    key: &Value,
) -> Result<Value, EvalError> {
    Ok(value_to_text(pg_json_get(target, key)?))
}

/// `#>`: get JSON sub-object at path `'{a,b,c}'` or text array. Returns Json.
pub(in crate::functions::json) fn pg_json_path_get(
    target: &Value,
    path_lit: &Value,
) -> Result<Value, EvalError> {
    let Some(target) = require_pg_target(target, "pg_json_path_get")? else {
        return Ok(Value::Null);
    };
    let target = target.as_ref();
    let keys = match path_lit {
        Value::Null => return Ok(Value::Null),
        Value::String(_) => match parse_pg_path_literal(path_lit) {
            Some(k) => k,
            None => return Ok(Value::Null),
        },
        Value::Array(_) => {
            collect_string_array(path_lit).ok_or_else(|| EvalError::ArgumentType {
                function: "pg_json_path_get",
                position: 2,
                expected: "a text path array",
                got: path_lit.type_name(),
            })?
        }
        other => {
            return Err(EvalError::ArgumentType {
                function: "pg_json_path_get",
                position: 2,
                expected: "a text path",
                got: other.type_name(),
            });
        }
    };
    let mut current = target;
    for key in &keys {
        current = match current {
            Value::Object(map) => match map.get(key.as_str()) {
                Some(v) => v,
                None => return Ok(Value::Null),
            },
            Value::Array(arr) => match key.parse::<usize>().ok().and_then(|i| arr.get(i)) {
                Some(v) => v,
                None => return Ok(Value::Null),
            },
            _ => return Ok(Value::Null),
        };
    }
    Ok(current.clone())
}

/// `#>>`: like `#>` but returns result as String. Returns String.
pub(in crate::functions::json) fn pg_json_path_get_text(
    target: &Value,
    path_lit: &Value,
) -> Result<Value, EvalError> {
    Ok(value_to_text(pg_json_path_get(target, path_lit)?))
}

/// Parse PG path literal `'{a,b,c}'` into a vec of keys.
/// Returns `None` for malformed input (missing braces, etc.).
fn parse_pg_path_literal(v: &Value) -> Option<Vec<String>> {
    let s = v.as_str()?;
    let s = s.trim();
    if !s.starts_with('{') || !s.ends_with('}') {
        return None;
    }
    let inner = &s[1..s.len() - 1];
    if inner.is_empty() {
        return Some(vec![]);
    }
    Some(inner.split(',').map(|k| k.trim().to_string()).collect())
}

pub(in crate::functions::json) fn value_to_text(val: Value) -> Value {
    match val {
        Value::Null => Value::Null,
        Value::String(s) => Value::String(s),
        other => Value::String(crate::value_ops::value_to_display_string(&other)),
    }
}

pub(super) fn collect_string_array(v: &Value) -> Option<Vec<String>> {
    match v {
        Value::Array(arr) => arr
            .iter()
            .map(|v| v.as_str().map(|s| s.to_string()))
            .collect(),
        Value::String(s) => Some(vec![s.clone()]),
        _ => None,
    }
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

    #[test]
    fn get_object_field() {
        let o = obj(&[("key", Value::Integer(42))]);
        assert_eq!(
            pg_json_get(&o, &Value::String("key".into())).unwrap(),
            Value::Integer(42)
        );
    }

    #[test]
    fn get_missing_field_is_null() {
        let o = obj(&[]);
        assert_eq!(
            pg_json_get(&o, &Value::String("missing".into())).unwrap(),
            Value::Null
        );
    }

    #[test]
    fn get_array_by_index() {
        let a = arr(vec![Value::Integer(10), Value::Integer(20)]);
        assert_eq!(
            pg_json_get(&a, &Value::Integer(1)).unwrap(),
            Value::Integer(20)
        );
    }

    #[test]
    fn get_array_out_of_bounds_is_null() {
        let a = arr(vec![Value::Integer(10)]);
        assert_eq!(pg_json_get(&a, &Value::Integer(5)).unwrap(), Value::Null);
    }

    #[test]
    fn get_text_returns_string() {
        let o = obj(&[("k", Value::Integer(7))]);
        assert_eq!(
            pg_json_get_text(&o, &Value::String("k".into())).unwrap(),
            Value::String("7".into())
        );
    }

    #[test]
    fn get_text_missing_is_null() {
        let o = obj(&[]);
        assert_eq!(
            pg_json_get_text(&o, &Value::String("no".into())).unwrap(),
            Value::Null
        );
    }

    #[test]
    fn path_get_nested() {
        let inner = obj(&[("c", Value::String("deep".into()))]);
        let mid = obj(&[("b", inner)]);
        let root = obj(&[("a", mid)]);
        let path = Value::String("{a,b,c}".into());
        assert_eq!(
            pg_json_path_get(&root, &path).unwrap(),
            Value::String("deep".into())
        );
    }

    #[test]
    fn path_get_missing_returns_null() {
        let root = obj(&[("a", Value::Integer(1))]);
        let path = Value::String("{a,b}".into());
        assert_eq!(pg_json_path_get(&root, &path).unwrap(), Value::Null);
    }

    #[test]
    fn path_get_malformed_path_returns_null() {
        let root = obj(&[]);
        assert_eq!(
            pg_json_path_get(&root, &Value::String("{a,b".into())).unwrap(),
            Value::Null
        );
    }

    #[test]
    fn path_get_text_returns_string() {
        let inner = obj(&[("v", Value::Integer(99))]);
        let root = obj(&[("x", inner)]);
        assert_eq!(
            pg_json_path_get_text(&root, &Value::String("{x,v}".into())).unwrap(),
            Value::String("99".into())
        );
    }

    #[test]
    fn get_text_object_and_array_render_as_json() {
        let doc = Value::String(r#"{"a":{"b":1},"arr":[1,2]}"#.into());
        assert_eq!(
            pg_json_get_text(&doc, &Value::String("a".into())).unwrap(),
            Value::String(r#"{"b":1}"#.into())
        );
        assert_eq!(
            pg_json_get_text(&doc, &Value::String("arr".into())).unwrap(),
            Value::String("[1,2]".into())
        );
    }

    #[test]
    fn get_text_large_u64_decimal_renders_as_digits() {
        let doc = Value::String(r#"{"a":18446744073709551615}"#.into());
        assert_eq!(
            pg_json_get_text(&doc, &Value::String("a".into())).unwrap(),
            Value::String("18446744073709551615".into())
        );
    }

    #[test]
    fn path_get_text_nested_object_renders_as_json() {
        let doc = Value::String(r#"{"a":{"b":{"c":1}}}"#.into());
        assert_eq!(
            pg_json_path_get_text(&doc, &Value::String("{a,b}".into())).unwrap(),
            Value::String(r#"{"c":1}"#.into())
        );
    }
}
