// SPDX-License-Identifier: Apache-2.0

//! Array scalar functions.

use super::shared::req_array_arg;
use crate::expr::EvalError;
use nodedb_types::Value;

pub(super) fn try_eval(name: &str, args: &[Value]) -> Option<Result<Value, EvalError>> {
    eval_inner(name, args)
}

fn eval_inner(name: &str, args: &[Value]) -> Option<Result<Value, EvalError>> {
    let r = match name {
        "array_length" => req_array_arg(args, 0, "array_length")
            .map(|opt| opt.map_or(Value::Null, |a| Value::Integer(a.len() as i64))),
        "cardinality" => req_array_arg(args, 0, "cardinality")
            .map(|opt| opt.map_or(Value::Null, |a| Value::Integer(a.len() as i64))),
        // A NULL array takes the element as its first one.
        "array_append" => req_array_arg(args, 0, "array_append").map(|opt| {
            let mut arr = opt.unwrap_or_default().to_vec();
            arr.extend(args.get(1).cloned());
            Value::Array(arr)
        }),
        "array_prepend" => req_array_arg(args, 1, "array_prepend").map(|opt| {
            let a = opt.unwrap_or_default();
            let mut arr = Vec::with_capacity(a.len() + 1);
            arr.push(args.first().cloned().unwrap_or(Value::Null));
            arr.extend_from_slice(a);
            Value::Array(arr)
        }),
        "array_remove" => req_array_arg(args, 0, "array_remove").map(|opt| {
            opt.map_or(Value::Null, |a| {
                let needle = args.get(1).unwrap_or(&Value::Null);
                Value::Array(a.iter().filter(|v| *v != needle).cloned().collect())
            })
        }),
        "array_concat" => eval_array_concat("array_concat", args),
        "array_cat" => eval_array_concat("array_cat", args),
        "array_distinct" => req_array_arg(args, 0, "array_distinct").map(|opt| {
            opt.map_or(Value::Null, |a| {
                let mut unique = Vec::new();
                for v in a {
                    if !unique.contains(v) {
                        unique.push(v.clone());
                    }
                }
                Value::Array(unique)
            })
        }),
        "array_contains" => req_array_arg(args, 0, "array_contains").map(|opt| {
            opt.map_or(Value::Null, |a| {
                let needle = args.get(1).unwrap_or(&Value::Null);
                Value::Bool(a.contains(needle))
            })
        }),
        "array_position" => req_array_arg(args, 0, "array_position").map(|opt| {
            opt.map_or(Value::Null, |a| {
                let needle = args.get(1).unwrap_or(&Value::Null);
                match a.iter().position(|v| v == needle) {
                    Some(pos) => Value::Integer((pos + 1) as i64),
                    None => Value::Null,
                }
            })
        }),
        "array_reverse" => req_array_arg(args, 0, "array_reverse").map(|opt| {
            opt.map_or(Value::Null, |a| {
                let mut reversed = a.to_vec();
                reversed.reverse();
                Value::Array(reversed)
            })
        }),
        // `ARRAY[a, b, ...]` with a non-literal element lowers to this call,
        // so the array is built per row from the evaluated elements. A NULL
        // element stays a NULL element.
        "make_array" => Ok(Value::Array(args.to_vec())),
        _ => return None,
    };
    Some(r)
}

fn eval_array_concat(function: &'static str, args: &[Value]) -> Result<Value, EvalError> {
    // A NULL array adds nothing. Two of them are NULL.
    let (left, right) = match (
        req_array_arg(args, 0, function)?,
        req_array_arg(args, 1, function)?,
    ) {
        (None, None) => return Ok(Value::Null),
        (left, right) => (left.unwrap_or_default(), right.unwrap_or_default()),
    };
    let mut result = Vec::with_capacity(left.len() + right.len());
    result.extend_from_slice(left);
    result.extend_from_slice(right);
    Ok(Value::Array(result))
}
