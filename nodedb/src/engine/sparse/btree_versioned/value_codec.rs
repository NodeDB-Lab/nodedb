// SPDX-License-Identifier: BUSL-1.1

//! Order-preserving ASCII-safe value codec for versioned secondary indexes.
//!
//! Every indexed scalar encodes into a UTF-8 string whose byte order matches
//! the value's natural order:
//! - `Bool`: `"b:0"` (`false`) < `"b:1"` (`true`)
//! - `Int` (`i64`) and finite `Float` (`f64`): unified 22-char
//!   `"n:{ieee_ordered_u64:016x}{delta_u16:04x}"`:
//!   - `-0.0` normalizes to `+0.0`.
//!   - `NaN` is excluded (returns `None`).
//!   - IEEE-754 total-order flip orders all finite floats and infinities.
//!   - Every finite `f64` emits tiebreaker `0x8000` (`delta = 0`).
//!   - Every `i64` emits `delta = (v as i128) - ((v as f64) as i128)` shifted by
//!     `0x8000`, so `2_i64` and `2.0_f64` share the exact same key and integers
//!     past `2^53` stay strictly ordered.
//! - `Text`: `"s:"` + raw UTF-8 (the `:{doc_id}` suffix is split from the
//!   right by fixed `DOC_ID_LEN = 8`, so `:` inside text stays intact).
//!
//! Cross-type byte order is `Bool ("b:") < Number ("n:") < Text ("s:")`.

/// Metadata key stored in `INDEXES_VERSIONED` recording the index value format.
/// The leading `__meta:` prefix never collides with numeric `{db}:{tenant}:...`
/// index entry keys.
pub const INDEX_FORMAT_VERSION_KEY: &str = "__meta:index_format_version";

/// Current versioned secondary-index value format.
pub const INDEX_FORMAT_VERSION_VALUE: &[u8] = b"2";

/// Encode a boolean scalar.
#[inline]
pub fn encode_bool(value: bool) -> String {
    if value {
        "b:1".to_string()
    } else {
        "b:0".to_string()
    }
}

/// Encode a UTF-8 text scalar.
#[inline]
pub fn encode_text(value: &str) -> String {
    let mut out = String::with_capacity(2 + value.len());
    out.push_str("s:");
    out.push_str(value);
    out
}

/// IEEE-754 total-order flip for a non-`NaN` `f64` with `-0.0` normalized to
/// `+0.0`.
#[inline]
fn ieee_ordered_u64(value: f64) -> u64 {
    let normalized = if value == 0.0 { 0.0_f64 } else { value };
    let bits = normalized.to_bits();
    if (bits >> 63) != 0 {
        !bits
    } else {
        bits ^ (1u64 << 63)
    }
}

/// Encode a finite or infinite `f64`. Returns `None` for `NaN`.
#[inline]
pub fn encode_f64(value: f64) -> Option<String> {
    if value.is_nan() {
        return None;
    }
    let ordered = ieee_ordered_u64(value);
    Some(format!("n:{ordered:016x}8000"))
}

/// Encode a signed 64-bit integer using the unified numeric format.
#[inline]
pub fn encode_i64(value: i64) -> String {
    let as_f64 = value as f64;
    let ordered = ieee_ordered_u64(as_f64);
    let delta = (value as i128) - (as_f64 as i128);
    let delta_u16 = (delta + 0x8000) as u16;
    format!("n:{ordered:016x}{delta_u16:04x}")
}

/// Encode an unsigned 64-bit integer using the unified numeric format,
/// preserving exact precision above `i64::MAX` via an `i128` delta.
#[inline]
pub fn encode_u64(value: u64) -> String {
    let as_f64 = value as f64;
    let ordered = ieee_ordered_u64(as_f64);
    let delta = (value as i128) - (as_f64 as i128);
    let delta_u16 = (delta + 0x8000) as u16;
    format!("n:{ordered:016x}{delta_u16:04x}")
}

/// Encode a `Decimal` numerically: exact `i64` values use [`encode_i64`];
/// fractional or wider values use [`encode_f64`].
#[inline]
pub fn encode_decimal(value: &rust_decimal::Decimal) -> Option<String> {
    use rust_decimal::prelude::ToPrimitive;
    if value.scale() == 0
        && let Some(i) = value.to_i64()
    {
        return Some(encode_i64(i));
    }
    value.to_f64().and_then(encode_f64)
}

/// Encode a `serde_json::Value` scalar into the order-preserving index key
/// representation. Returns `None` for `Null`, `NaN`, arrays, and objects.
pub fn encode_json_scalar(val: &serde_json::Value) -> Option<String> {
    match val {
        serde_json::Value::Bool(b) => Some(encode_bool(*b)),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Some(encode_i64(i))
            } else if let Some(u) = n.as_u64() {
                Some(encode_u64(u))
            } else {
                n.as_f64().and_then(encode_f64)
            }
        }
        serde_json::Value::String(s) => Some(encode_text(s)),
        serde_json::Value::Null | serde_json::Value::Array(_) | serde_json::Value::Object(_) => {
            None
        }
    }
}

/// Encode a `nodedb_types::Value` scalar into the order-preserving index key
/// representation.
pub fn encode_typed_value(val: &nodedb_types::Value) -> Option<String> {
    match val {
        nodedb_types::Value::Bool(b) => Some(encode_bool(*b)),
        nodedb_types::Value::Integer(i) => Some(encode_i64(*i)),
        nodedb_types::Value::Float(f) => encode_f64(*f),
        nodedb_types::Value::String(s) => Some(encode_text(s)),
        nodedb_types::Value::Uuid(u) => Some(encode_text(u)),
        nodedb_types::Value::Ulid(u) => Some(encode_text(u)),
        nodedb_types::Value::Decimal(d) => encode_decimal(d),
        _ => None,
    }
}

/// Encode a raw legacy string value as text (`"s:..."`) when no typed value is
/// available, leaving already-encoded values (`"b:"` / `"n:"` / `"s:"`) as-is
/// only if `already_encoded` is true.
#[inline]
pub fn encode_str_as_text(raw: &str) -> String {
    encode_text(raw)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numeric_i64_ordering_preserves_full_range_and_precision() {
        let vals = [
            i64::MIN,
            i64::MIN + 1,
            -100,
            -5,
            -1,
            0,
            1,
            2,
            10,
            (1i64 << 53) - 1,
            1i64 << 53,
            (1i64 << 53) + 1,
            (1i64 << 53) + 2,
            (1i64 << 53) + 3,
            i64::MAX - 1,
            i64::MAX,
        ];
        let encoded: Vec<String> = vals.iter().copied().map(encode_i64).collect();
        for w in encoded.windows(2) {
            assert!(
                w[0] < w[1],
                "expected {} < {} in encoded byte order",
                w[0],
                w[1]
            );
        }
    }

    #[test]
    fn float_and_int_share_unified_numeric_order() {
        assert_eq!(encode_f64(-0.0), encode_f64(0.0));
        assert_eq!(encode_f64(0.0).as_deref(), Some(encode_i64(0).as_str()));
        assert_eq!(encode_f64(2.0).as_deref(), Some(encode_i64(2).as_str()));
        assert_eq!(encode_f64(-5.0).as_deref(), Some(encode_i64(-5).as_str()));
        assert_eq!(encode_f64(f64::NAN), None);

        let ordered = [
            encode_f64(f64::NEG_INFINITY).expect("neg inf"),
            encode_f64(-1e100).expect("small neg"),
            encode_i64(i64::MIN),
            encode_f64(-0.5).expect("neg half"),
            encode_i64(0),
            encode_f64(0.5).expect("pos half"),
            encode_i64(2),
            encode_f64(2.5).expect("two half"),
            encode_i64(10),
            encode_i64(i64::MAX),
            encode_f64(1e100).expect("large pos"),
            encode_f64(f64::INFINITY).expect("pos inf"),
        ];
        for w in ordered.windows(2) {
            assert!(w[0] < w[1], "expected {} < {}", w[0], w[1]);
        }
    }

    #[test]
    fn cross_type_and_text_with_colons() {
        let b0 = encode_bool(false);
        let b1 = encode_bool(true);
        let n0 = encode_i64(-1);
        let s_ts1 = encode_text("2025-01-01T00:00:00Z");
        let s_ts2 = encode_text("2025-12-31T23:59:59Z");
        assert!(b0 < b1);
        assert!(b1 < n0);
        assert!(n0 < s_ts1);
        assert!(s_ts1 < s_ts2);
    }

    #[test]
    fn u64_above_i64_max_and_decimal_sort_numerically() {
        let u1 = encode_u64(i64::MAX as u64 + 1);
        let u2 = encode_u64(u64::MAX - 1);
        let u3 = encode_u64(u64::MAX);
        assert!(encode_i64(i64::MAX) < u1);
        assert!(u1 < u2);
        assert!(u2 < u3);

        use std::str::FromStr;
        let d_neg =
            encode_decimal(&rust_decimal::Decimal::from_str("-10.5").expect("dec")).expect("enc");
        let d_zero =
            encode_decimal(&rust_decimal::Decimal::from_str("0").expect("dec")).expect("enc");
        let d_two =
            encode_decimal(&rust_decimal::Decimal::from_str("2.00").expect("dec")).expect("enc");
        let d_ten =
            encode_decimal(&rust_decimal::Decimal::from_str("10.25").expect("dec")).expect("enc");
        assert!(d_neg < d_zero);
        assert!(d_zero < d_two);
        assert_eq!(d_two, encode_i64(2));
        assert!(d_two < d_ten);
    }

    #[test]
    fn json_scalar_excludes_null_array_object() {
        assert_eq!(encode_json_scalar(&serde_json::Value::Null), None);
        assert_eq!(encode_json_scalar(&serde_json::json!([1, 2])), None);
        assert_eq!(encode_json_scalar(&serde_json::json!({"a": 1})), None);
        assert_eq!(
            encode_json_scalar(&serde_json::json!(42)),
            Some(encode_i64(42))
        );
        assert_eq!(
            encode_json_scalar(&serde_json::json!(true)),
            Some(encode_bool(true))
        );
        assert_eq!(
            encode_json_scalar(&serde_json::json!("abc")),
            Some(encode_text("abc"))
        );
    }
}
