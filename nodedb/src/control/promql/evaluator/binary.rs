// SPDX-License-Identifier: BUSL-1.1

//! Binary operation evaluation.

use std::collections::BTreeMap;

use super::super::ast::BinOp;
use super::super::error::PromqlError;
use super::super::types::*;
use super::helpers::match_key;

pub fn eval_binary_op(
    op: BinOp,
    lhs: Value,
    rhs: Value,
    return_bool: bool,
    ts: i64,
) -> Result<Value, PromqlError> {
    match (&lhs, &rhs) {
        (Value::Scalar(a, _), Value::Scalar(b, _)) => {
            Ok(Value::Scalar(apply_binop(op, *a, *b, return_bool), ts))
        }
        (Value::Vector(vec), Value::Scalar(s, _)) => {
            let result: Vec<InstantSample> = vec
                .iter()
                .map(|v| InstantSample {
                    labels: v.labels.clone(),
                    value: apply_binop(op, v.value, *s, return_bool),
                    timestamp_ms: v.timestamp_ms,
                })
                .collect();
            Ok(Value::Vector(result))
        }
        (Value::Scalar(s, _), Value::Vector(vec)) => {
            let result: Vec<InstantSample> = vec
                .iter()
                .map(|v| InstantSample {
                    labels: v.labels.clone(),
                    value: apply_binop(op, *s, v.value, return_bool),
                    timestamp_ms: v.timestamp_ms,
                })
                .collect();
            Ok(Value::Vector(result))
        }
        (Value::Vector(left), Value::Vector(right)) => {
            eval_vector_binop(op, left, right, return_bool, ts)
        }
        _ => Err(PromqlError::TypeError {
            context: "binary op".to_string(),
            detail: "unsupported operation between matrix types".to_string(),
        }),
    }
}

fn eval_vector_binop(
    op: BinOp,
    left: &[InstantSample],
    right: &[InstantSample],
    return_bool: bool,
    ts: i64,
) -> Result<Value, PromqlError> {
    let right_map: BTreeMap<String, &InstantSample> =
        right.iter().map(|s| (match_key(&s.labels), s)).collect();

    let mut result = Vec::new();
    for l in left {
        let key = match_key(&l.labels);
        // A set operator picks left samples and keeps each with its labels.
        if op.is_set_op() {
            let matched = right_map.contains_key(&key);
            let kept = match op {
                BinOp::And => matched,
                BinOp::Unless => !matched,
                _ => true,
            };
            if kept {
                result.push(l.clone());
            }
            continue;
        }
        if let Some(r) = right_map.get(&key) {
            let val = apply_binop(op, l.value, r.value, return_bool);
            if !val.is_nan() || !op.is_comparison() || return_bool {
                let mut labels = l.labels.clone();
                labels.remove("__name__");
                result.push(InstantSample {
                    labels,
                    value: val,
                    timestamp_ms: ts,
                });
            }
        }
    }

    if matches!(op, BinOp::Or) {
        let left_keys: std::collections::HashSet<String> =
            left.iter().map(|s| match_key(&s.labels)).collect();
        for r in right {
            if !left_keys.contains(&match_key(&r.labels)) {
                result.push(r.clone());
            }
        }
    }

    Ok(Value::Vector(result))
}

fn apply_binop(op: BinOp, a: f64, b: f64, return_bool: bool) -> f64 {
    match op {
        BinOp::Add => a + b,
        BinOp::Sub => a - b,
        BinOp::Mul => a * b,
        BinOp::Div => a / b,
        BinOp::Mod => a % b,
        BinOp::Pow => a.powf(b),
        BinOp::Eq => bool_result(a == b, return_bool, a),
        BinOp::Neq => bool_result(a != b, return_bool, a),
        BinOp::Lt => bool_result(a < b, return_bool, a),
        BinOp::Gt => bool_result(a > b, return_bool, a),
        BinOp::Lte => bool_result(a <= b, return_bool, a),
        BinOp::Gte => bool_result(a >= b, return_bool, a),
        BinOp::And | BinOp::Or | BinOp::Unless => a,
    }
}

fn bool_result(cond: bool, return_bool: bool, original: f64) -> f64 {
    if return_bool {
        if cond { 1.0 } else { 0.0 }
    } else if cond {
        original
    } else {
        f64::NAN
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(name: &str, host: &str, value: f64) -> InstantSample {
        InstantSample {
            labels: BTreeMap::from([
                ("__name__".to_string(), name.to_string()),
                ("host".to_string(), host.to_string()),
            ]),
            value,
            timestamp_ms: 1,
        }
    }

    /// The `name@host=value` of each result sample.
    fn eval(op: BinOp) -> Vec<String> {
        let left = Value::Vector(vec![sample("l", "a", 1.0), sample("l", "b", 2.0)]);
        let right = Value::Vector(vec![sample("r", "b", 9.0), sample("r", "c", 8.0)]);
        let Value::Vector(out) = eval_binary_op(op, left, right, false, 1).expect("evaluates")
        else {
            panic!("a set operator answers a vector");
        };
        out.iter()
            .map(|s| {
                let name = s.labels.get("__name__").map_or("", String::as_str);
                format!("{name}@{}={}", s.labels["host"], s.value)
            })
            .collect()
    }

    #[test]
    fn set_operators_keep_the_samples_with_their_labels() {
        assert_eq!(eval(BinOp::And), ["l@b=2"]);
        assert_eq!(eval(BinOp::Unless), ["l@a=1"]);
        assert_eq!(eval(BinOp::Or), ["l@a=1", "l@b=2", "r@c=8"]);
    }
}
