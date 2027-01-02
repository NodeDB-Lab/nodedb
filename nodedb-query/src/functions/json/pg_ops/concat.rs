// SPDX-License-Identifier: Apache-2.0

//! `jsonb || jsonb`.

use super::access::require_pg_target;
use crate::expr::EvalError;
use nodedb_types::Value;

/// `a || b` over two documents. Two objects merge, and `b` wins a shared key.
/// Any other pair joins as arrays, where a value that is no array counts as an
/// array of itself. NULL when either side is NULL.
pub(in crate::functions::json) fn pg_json_concat(a: &Value, b: &Value) -> Result<Value, EvalError> {
    let Some(left) = require_pg_target(a, "pg_json_concat")? else {
        return Ok(Value::Null);
    };
    let Some(right) = require_pg_target(b, "pg_json_concat")? else {
        return Ok(Value::Null);
    };
    Ok(match (left.into_owned(), right.into_owned()) {
        (Value::Object(mut merged), Value::Object(overlay)) => {
            merged.extend(overlay);
            Value::Object(merged)
        }
        (left, right) => {
            let mut items = elements(left);
            items.extend(elements(right));
            Value::Array(items)
        }
    })
}

fn elements(value: Value) -> Vec<Value> {
    match value {
        Value::Array(items) => items,
        single => vec![single],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn doc(text: &str) -> Value {
        Value::String(text.into())
    }

    fn joined(a: &str, b: &str) -> Value {
        pg_json_concat(&doc(a), &doc(b)).unwrap()
    }

    #[test]
    fn two_objects_merge_and_the_right_side_wins() {
        let Value::Object(map) = joined(r#"{"a":1,"b":1}"#, r#"{"b":2}"#) else {
            panic!("expected an object");
        };
        assert_eq!(map.get("a"), Some(&Value::Integer(1)));
        assert_eq!(map.get("b"), Some(&Value::Integer(2)));
    }

    #[test]
    fn any_other_pair_joins_as_arrays() {
        let one = Value::Integer(1);
        assert_eq!(
            joined("1", "1"),
            Value::Array(vec![one.clone(), one.clone()])
        );
        assert_eq!(joined("[1]", "1"), Value::Array(vec![one.clone(), one]));
    }

    #[test]
    fn a_null_side_answers_null() {
        assert_eq!(pg_json_concat(&Value::Null, &doc("1")), Ok(Value::Null));
    }
}
