// SPDX-License-Identifier: Apache-2.0

//! Conditional scalar functions: coalesce, nullif, greatest, least.

use crate::value_ops::{coerced_eq, compare_extremum_values};
use nodedb_types::Value;

pub(super) fn try_eval(name: &str, args: &[Value]) -> Option<Value> {
    let v = match name {
        "coalesce" => {
            for arg in args {
                if !arg.is_null() {
                    return Some(arg.clone());
                }
            }
            Value::Null
        }
        "nullif" => {
            if args.len() >= 2 && coerced_eq(&args[0], &args[1]) {
                Value::Null
            } else {
                args.first().cloned().unwrap_or(Value::Null)
            }
        }
        "greatest" => args
            .iter()
            .filter(|v| !v.is_null())
            .max_by(|a, b| compare_extremum_values(a, b))
            .cloned()
            .unwrap_or(Value::Null),
        "least" => args
            .iter()
            .filter(|v| !v.is_null())
            .min_by(|a, b| compare_extremum_values(a, b))
            .cloned()
            .unwrap_or(Value::Null),
        _ => return None,
    };
    Some(v)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn greatest_and_least_order_text_lexicographically() {
        let args = [Value::String("10".into()), Value::String("9".into())];
        assert_eq!(try_eval("greatest", &args), Some(Value::String("9".into())));
        assert_eq!(try_eval("least", &args), Some(Value::String("10".into())));
    }
}
