// SPDX-License-Identifier: Apache-2.0

//! PostgreSQL JSON containment and key-existence operators (`@>`, `<@`, `?`, `?&`, `?|`).

use super::super::super::shared::req_text_arg;
use super::access::{collect_string_array, require_pg_target};
use crate::expr::EvalError;
use nodedb_types::Value;

/// `@>`: true iff every (key,value) pair in `b` is present in `a` (recursive).
pub(in crate::functions::json) fn pg_json_contains(
    a: &Value,
    b: &Value,
) -> Result<Value, EvalError> {
    let Some(ca) = require_pg_target(a, "pg_json_contains")? else {
        return Ok(Value::Null);
    };
    let Some(cb) = require_pg_target(b, "pg_json_contains")? else {
        return Ok(Value::Null);
    };
    Ok(Value::Bool(json_contains(ca.as_ref(), cb.as_ref())))
}

/// `<@`: reverse of `@>` — true iff `a` is contained by `b`.
pub(in crate::functions::json) fn pg_json_contained_by(
    a: &Value,
    b: &Value,
) -> Result<Value, EvalError> {
    let Some(ca) = require_pg_target(a, "pg_json_contained_by")? else {
        return Ok(Value::Null);
    };
    let Some(cb) = require_pg_target(b, "pg_json_contained_by")? else {
        return Ok(Value::Null);
    };
    Ok(Value::Bool(json_contains(cb.as_ref(), ca.as_ref())))
}

/// `?`: true iff `key` exists as a top-level key in object, or as element in array.
pub(in crate::functions::json) fn pg_json_has_key(
    target: &Value,
    key: &Value,
) -> Result<Value, EvalError> {
    let Some(target) = require_pg_target(target, "pg_json_has_key")? else {
        return Ok(Value::Null);
    };
    let Some(k) =
        req_text_arg(std::slice::from_ref(key), 0, "pg_json_has_key").map_err(|e| match e {
            EvalError::ArgumentType {
                function,
                expected,
                got,
                ..
            } => EvalError::ArgumentType {
                function,
                position: 2,
                expected,
                got,
            },
            other => other,
        })?
    else {
        return Ok(Value::Null);
    };
    Ok(Value::Bool(has_key(target.as_ref(), &k)))
}

/// `?&`: true iff ALL keys in `keys` array exist in target.
pub(in crate::functions::json) fn pg_json_has_all_keys(
    target: &Value,
    keys: &Value,
) -> Result<Value, EvalError> {
    let Some(target) = require_pg_target(target, "pg_json_has_all_keys")? else {
        return Ok(Value::Null);
    };
    if matches!(keys, Value::Null) {
        return Ok(Value::Null);
    }
    let key_list = collect_string_array(keys).ok_or_else(|| EvalError::ArgumentType {
        function: "pg_json_has_all_keys",
        position: 2,
        expected: "a text array",
        got: keys.type_name(),
    })?;
    let result = key_list.iter().all(|k| has_key(target.as_ref(), k));
    Ok(Value::Bool(result))
}

/// `?|`: true iff ANY key in `keys` array exists in target.
pub(in crate::functions::json) fn pg_json_has_any_key(
    target: &Value,
    keys: &Value,
) -> Result<Value, EvalError> {
    let Some(target) = require_pg_target(target, "pg_json_has_any_key")? else {
        return Ok(Value::Null);
    };
    if matches!(keys, Value::Null) {
        return Ok(Value::Null);
    }
    let key_list = collect_string_array(keys).ok_or_else(|| EvalError::ArgumentType {
        function: "pg_json_has_any_key",
        position: 2,
        expected: "a text array",
        got: keys.type_name(),
    })?;
    let result = key_list.iter().any(|k| has_key(target.as_ref(), k));
    Ok(Value::Bool(result))
}

fn has_key(target: &Value, k: &str) -> bool {
    match target {
        Value::Object(map) => map.contains_key(k),
        Value::Array(arr) => arr.iter().any(|v| v.as_str() == Some(k)),
        _ => false,
    }
}

/// Recursive containment check for `@>`.
///
/// For objects: every (key, value) in `b` must exist in `a` recursively.
/// For arrays: every element of `b` must appear as an element of `a`
///   (equality check, not recursive containment for non-object elements).
/// For scalars: `a == b`.
fn json_contains(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Object(a_map), Value::Object(b_map)) => b_map.iter().all(|(k, bv)| {
            a_map
                .get(k.as_str())
                .is_some_and(|av| json_contains(av, bv))
        }),
        (Value::Array(a_arr), Value::Array(b_arr)) => b_arr.iter().all(|bv| {
            a_arr.iter().any(|av| match (av, bv) {
                (Value::Object(_), Value::Object(_)) => json_contains(av, bv),
                _ => av == bv,
            })
        }),
        _ => a == b,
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
    fn contains_exact_match() {
        let a = obj(&[("a", Value::Integer(1))]);
        let b = obj(&[("a", Value::Integer(1))]);
        assert_eq!(pg_json_contains(&a, &b).unwrap(), Value::Bool(true));
    }

    #[test]
    fn contains_superset() {
        let a = obj(&[("a", Value::Integer(1)), ("b", Value::Integer(2))]);
        let b = obj(&[("a", Value::Integer(1))]);
        assert_eq!(pg_json_contains(&a, &b).unwrap(), Value::Bool(true));
    }

    #[test]
    fn contains_missing_key_false() {
        let a = obj(&[("a", Value::Integer(1))]);
        let b = obj(&[("a", Value::Integer(1)), ("b", Value::Integer(2))]);
        assert_eq!(pg_json_contains(&a, &b).unwrap(), Value::Bool(false));
    }

    #[test]
    fn contains_nested_object() {
        let inner_a = obj(&[("x", Value::Integer(1)), ("y", Value::Integer(2))]);
        let inner_b = obj(&[("x", Value::Integer(1))]);
        let a = obj(&[("n", inner_a)]);
        let b = obj(&[("n", inner_b)]);
        assert_eq!(pg_json_contains(&a, &b).unwrap(), Value::Bool(true));
    }

    #[test]
    fn contains_array_subset() {
        let a = arr(vec![
            Value::Integer(1),
            Value::Integer(2),
            Value::Integer(3),
        ]);
        let b = arr(vec![Value::Integer(1), Value::Integer(2)]);
        assert_eq!(pg_json_contains(&a, &b).unwrap(), Value::Bool(true));
    }

    #[test]
    fn contains_array_missing_elem() {
        let a = arr(vec![Value::Integer(1), Value::Integer(2)]);
        let b = arr(vec![Value::Integer(3)]);
        assert_eq!(pg_json_contains(&a, &b).unwrap(), Value::Bool(false));
    }

    #[test]
    fn contained_by_reverse() {
        let small = obj(&[("a", Value::Integer(1))]);
        let big = obj(&[("a", Value::Integer(1)), ("b", Value::Integer(2))]);
        assert_eq!(
            pg_json_contained_by(&small, &big).unwrap(),
            Value::Bool(true)
        );
        assert_eq!(
            pg_json_contained_by(&big, &small).unwrap(),
            Value::Bool(false)
        );
    }

    #[test]
    fn has_key_present() {
        let o = obj(&[("k", Value::Null)]);
        assert_eq!(
            pg_json_has_key(&o, &Value::String("k".into())).unwrap(),
            Value::Bool(true)
        );
    }

    #[test]
    fn has_key_missing() {
        let o = obj(&[]);
        assert_eq!(
            pg_json_has_key(&o, &Value::String("k".into())).unwrap(),
            Value::Bool(false)
        );
    }

    #[test]
    fn has_key_array_element() {
        let a = arr(vec![Value::String("x".into()), Value::String("y".into())]);
        assert_eq!(
            pg_json_has_key(&a, &Value::String("x".into())).unwrap(),
            Value::Bool(true)
        );
        assert_eq!(
            pg_json_has_key(&a, &Value::String("z".into())).unwrap(),
            Value::Bool(false)
        );
    }

    #[test]
    fn has_all_keys_success() {
        let o = obj(&[("a", Value::Null), ("b", Value::Null), ("c", Value::Null)]);
        let keys = arr(vec![Value::String("a".into()), Value::String("b".into())]);
        assert_eq!(pg_json_has_all_keys(&o, &keys).unwrap(), Value::Bool(true));
    }

    #[test]
    fn has_all_keys_partial_fail() {
        let o = obj(&[("a", Value::Null)]);
        let keys = arr(vec![Value::String("a".into()), Value::String("b".into())]);
        assert_eq!(pg_json_has_all_keys(&o, &keys).unwrap(), Value::Bool(false));
    }

    #[test]
    fn has_any_key_one_present() {
        let o = obj(&[("a", Value::Null)]);
        let keys = arr(vec![Value::String("a".into()), Value::String("b".into())]);
        assert_eq!(pg_json_has_any_key(&o, &keys).unwrap(), Value::Bool(true));
    }

    #[test]
    fn has_any_key_none_present() {
        let o = obj(&[("c", Value::Null)]);
        let keys = arr(vec![Value::String("a".into()), Value::String("b".into())]);
        assert_eq!(pg_json_has_any_key(&o, &keys).unwrap(), Value::Bool(false));
    }
}
