// SPDX-License-Identifier: BUSL-1.1

//! The text a document secondary index files a value under.
//!
//! One rule serves the writers of an index, the UNIQUE judge and the lookup
//! that probes it. Two values SQL calls equal file under one text, so an
//! index never changes the rows an equality finds.

use nodedb_types::Value;

/// The index text of `value`. `None` for a value no index entry names: NULL,
/// a float that is not finite, a container, or a geometry.
///
/// Numbers of every type share one text per value. The scale of a decimal
/// and the `.0` of a whole float do not reach it: `2`, `2.0` and `2.00` all
/// file under `2`.
pub(crate) fn index_value_text(value: &Value) -> Option<String> {
    match value {
        Value::String(text) | Value::Uuid(text) | Value::Ulid(text) => Some(text.clone()),
        Value::Bool(b) => Some(b.to_string()),
        Value::Integer(i) => Some(i.to_string()),
        // `-0.0` equals `0.0`. The text of a float carries no exponent.
        Value::Float(f) if *f == 0.0 => Some("0".to_string()),
        Value::Float(f) => f.is_finite().then(|| f.to_string()),
        Value::Decimal(d) => Some(d.normalize().to_string()),
        Value::DateTime(at) | Value::NaiveDateTime(at) => Some(at.to_iso8601()),
        Value::Duration(d) => Some(d.to_string()),
        Value::Bytes(bytes) => Some(base64::Engine::encode(
            &base64::engine::general_purpose::STANDARD_NO_PAD,
            bytes,
        )),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decimal(text: &str) -> Value {
        Value::Decimal(text.parse().expect("decimal"))
    }

    #[test]
    fn equal_numbers_share_one_text() {
        for (values, text) in [
            (
                vec![Value::Integer(2), Value::Float(2.0), decimal("2.00")],
                "2",
            ),
            (
                vec![Value::Float(1.1), decimal("1.1"), decimal("1.10")],
                "1.1",
            ),
            (
                vec![Value::Integer(0), Value::Float(-0.0), decimal("0.00")],
                "0",
            ),
            (
                vec![
                    Value::Float(1e20),
                    decimal("100000000000000000000"),
                    decimal("100000000000000000000.0"),
                ],
                "100000000000000000000",
            ),
        ] {
            for value in values {
                assert_eq!(index_value_text(&value).as_deref(), Some(text), "{value:?}");
            }
        }
    }

    #[test]
    fn text_keeps_its_characters() {
        for text in ["1.10", "", "A"] {
            assert_eq!(
                index_value_text(&Value::String(text.into())).as_deref(),
                Some(text)
            );
        }
    }

    #[test]
    fn a_value_with_no_scalar_text_has_no_entry() {
        for value in [
            Value::Null,
            Value::Float(f64::NAN),
            Value::Array(vec![Value::Integer(1)]),
        ] {
            assert_eq!(index_value_text(&value), None, "{value:?}");
        }
    }
}
