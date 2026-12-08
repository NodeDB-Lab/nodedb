// SPDX-License-Identifier: Apache-2.0

//! ID generation and detection scalar functions.

use super::shared::{bool_id_check, req_int_arg, req_text_arg};
use crate::expr::EvalError;
use nodedb_types::Value;

pub(super) fn try_eval(name: &str, args: &[Value]) -> Option<Result<Value, EvalError>> {
    eval_inner(name, args)
}

fn eval_inner(name: &str, args: &[Value]) -> Option<Result<Value, EvalError>> {
    let r = match name {
        "uuid" | "uuid_v4" | "gen_random_uuid" => {
            Ok(Value::String(nodedb_types::id_gen::uuid_v4()))
        }
        "uuid_v7" => Ok(Value::String(nodedb_types::id_gen::uuid_v7())),
        "ulid" => Ok(Value::String(nodedb_types::id_gen::ulid())),
        "cuid2" => Ok(Value::String(nodedb_types::id_gen::cuid2())),
        "nanoid" => eval_nanoid(args),
        "is_uuid" => bool_id_check(args, "is_uuid", nodedb_types::id_gen::is_uuid),
        "is_ulid" => bool_id_check(args, "is_ulid", nodedb_types::id_gen::is_ulid),
        "is_cuid2" => bool_id_check(args, "is_cuid2", nodedb_types::id_gen::is_cuid2),
        "is_nanoid" => bool_id_check(args, "is_nanoid", nodedb_types::id_gen::is_nanoid),
        "id_type" => req_text_arg(args, 0, "id_type").map(|opt| {
            opt.map_or(Value::Null, |s| {
                Value::String(
                    nodedb_types::id_gen::detect_id_type(&s)
                        .as_str()
                        .to_string(),
                )
            })
        }),
        "uuid_version" => req_text_arg(args, 0, "uuid_version").map(|opt| {
            opt.filter(|s| nodedb_types::id_gen::is_uuid(s))
                .map_or(Value::Null, |s| {
                    Value::Integer(nodedb_types::id_gen::uuid_version(&s) as i64)
                })
        }),
        "ulid_timestamp" => req_text_arg(args, 0, "ulid_timestamp").map(|opt| {
            opt.and_then(|s| nodedb_types::id_gen::ulid_timestamp_ms(&s))
                .map_or(Value::Null, |ms| Value::Integer(ms as i64))
        }),
        _ => return None,
    };
    Some(r)
}

fn eval_nanoid(args: &[Value]) -> Result<Value, EvalError> {
    if args.is_empty() {
        return Ok(Value::String(nodedb_types::id_gen::nanoid()));
    }
    let Some(len) = req_int_arg(args, 0, "nanoid")? else {
        return Ok(Value::Null);
    };
    if len <= 0 {
        return Err(EvalError::ArgumentValue {
            function: "nanoid",
            position: 1,
            reason: "length must be positive".into(),
        });
    }
    nodedb_types::id_gen::nanoid_with_length(len as usize)
        .map(Value::String)
        .map_err(|e| EvalError::ArgumentValue {
            function: "nanoid",
            position: 1,
            reason: e.to_string(),
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    const UUID: &str = "550e8400-e29b-41d4-a716-446655440000";

    fn eval(name: &str, arg: Value) -> Value {
        try_eval(name, &[arg])
            .expect("known function")
            .expect("eval ok")
    }

    #[test]
    fn id_type_of_null_is_null() {
        assert_eq!(eval("id_type", Value::Null), Value::Null);
    }

    #[test]
    fn id_type_of_text_still_answers() {
        assert_eq!(
            eval("id_type", Value::String(UUID.into())),
            Value::String("uuid".into())
        );
        assert_eq!(
            eval("id_type", Value::String(String::new())),
            Value::String("custom".into())
        );
    }

    #[test]
    fn uuid_version_of_null_or_non_uuid_is_null() {
        assert_eq!(eval("uuid_version", Value::Null), Value::Null);
        assert_eq!(
            eval("uuid_version", Value::String("not-a-uuid".into())),
            Value::Null
        );
    }

    #[test]
    fn uuid_version_of_a_uuid_answers_its_version() {
        assert_eq!(
            eval("uuid_version", Value::String(UUID.into())),
            Value::Integer(4)
        );
    }

    #[test]
    fn nanoid_accepts_the_longest_length_and_refuses_one_more() {
        let Value::String(id) = eval("nanoid", Value::Integer(255)) else {
            panic!("nanoid answers a string");
        };
        assert_eq!(id.len(), 255);
        for length in [256, 100_000] {
            let answer = try_eval("nanoid", &[Value::Integer(length)]).expect("known function");
            assert!(answer.is_err(), "nanoid({length}) must be refused");
        }
    }
}
