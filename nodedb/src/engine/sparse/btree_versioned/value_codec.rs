// SPDX-License-Identifier: BUSL-1.1

//! Order-preserving value codec for versioned secondary indexes.
//!
//! Every indexed scalar encodes into a UTF-8 string whose byte order is the
//! value's own order, and no encoding is a prefix of another. A key continues
//! with `:{doc_id}` after the value, so a prefix would let that `:` decide the
//! order.
//!
//! - `Bool`: `b:0` (`false`), then `b:1` (`true`).
//! - Numbers: `n:{ieee_ordered_u64:016x}{tie}`, one order over `i64`, `u64`,
//!   `f64` and `Decimal`. The hex part is the nearest `f64`. The tie orders
//!   the exact values that share it:
//!   - `8`: the value is the one that `f64` stands for.
//!   - `9{distance}`: above it by `distance`.
//!   - `7{complement}`: below it, each digit of the distance as `9 - digit`.
//! - Text: `s:{escaped}\x01`. The end mark sorts below every character. A
//!   text character at or below `\x02` is escaped, so a key holds no
//!   `\x00` before its version suffix.
//!
//! Types order as `b:`, `n:`, `s:`.

use nodedb_types::Value;
use rust_decimal::Decimal;

/// Metadata key stored in `INDEXES_VERSIONED` recording the index value format.
/// The leading `__meta:` prefix never collides with numeric `{db}:{tenant}:...`
/// index entry keys.
pub const INDEX_FORMAT_VERSION_KEY: &str = "__meta:index_format_version";

/// Current versioned secondary-index value format.
pub const INDEX_FORMAT_VERSION_VALUE: &[u8] = b"3";

/// Ends an encoded text. Below every character an escaped text holds.
const TEXT_END: char = '\u{1}';
/// Starts the escape of a character at or below itself.
const TEXT_ESCAPE: char = '\u{2}';

/// The digits of a distance: at most 14 whole ones, half the gap between two
/// `f64` at the top of the `Decimal` range, and the 28 a `Decimal` scale holds.
const DISTANCE_WHOLE: usize = 14;
const DISTANCE_SCALE: u32 = 28;

/// `f64` holds every whole number up to this magnitude.
const F64_EXACT_WHOLE: i128 = 1 << 53;

/// Encode a boolean scalar.
pub fn encode_bool(value: bool) -> String {
    if value { "b:1" } else { "b:0" }.to_string()
}

/// Encode a UTF-8 text scalar.
pub fn encode_text(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 3);
    out.push_str("s:");
    for c in value.chars() {
        match c {
            '\u{0}' => out.extend([TEXT_ESCAPE, '\u{1}']),
            TEXT_END => out.extend([TEXT_ESCAPE, '\u{2}']),
            TEXT_ESCAPE => out.extend([TEXT_ESCAPE, '\u{3}']),
            other => out.push(other),
        }
    }
    out.push(TEXT_END);
    out
}

/// The bits of a non-`NaN` `f64`, flipped so they order as the numbers do.
/// `-0.0` takes the bits of `0.0`.
fn ieee_ordered_u64(value: f64) -> u64 {
    let normalized = if value == 0.0 { 0.0_f64 } else { value };
    let bits = normalized.to_bits();
    if (bits >> 63) != 0 {
        !bits
    } else {
        bits ^ (1u64 << 63)
    }
}

/// The `f64` whose [`ieee_ordered_u64`] is `ordered`.
pub(super) fn f64_of_ordered(ordered: u64) -> f64 {
    f64::from_bits(if (ordered >> 63) != 0 {
        ordered ^ (1u64 << 63)
    } else {
        !ordered
    })
}

/// Encode a finite or infinite `f64`. Returns `None` for `NaN`.
pub fn encode_f64(value: f64) -> Option<String> {
    (!value.is_nan()).then(|| format!("n:{:016x}8", ieee_ordered_u64(value)))
}

/// Encode a signed 64-bit integer.
pub fn encode_i64(value: i64) -> String {
    encode_exact(i128::from(value), 0, value as f64)
}

/// Encode an unsigned 64-bit integer.
pub fn encode_u64(value: u64) -> String {
    encode_exact(i128::from(value), 0, value as f64)
}

/// Encode a `Decimal`. Equal values share one key at every scale, and two
/// different values never do.
pub fn encode_decimal(value: &Decimal) -> Option<String> {
    let value = value.normalize();
    // The text of the number parses to its nearest `f64`.
    let nearest: f64 = value.to_string().parse().ok()?;
    Some(encode_exact(value.mantissa(), value.scale(), nearest))
}

/// The key of the number `mantissa / 10^scale`, whose nearest `f64` is
/// `nearest`.
fn encode_exact(mantissa: i128, scale: u32, nearest: f64) -> String {
    let base = format!("n:{:016x}", ieee_ordered_u64(nearest));
    let (own_mantissa, own_scale) = f64_as_decimal(nearest);
    let common = scale.max(own_scale);
    let at_common = |mantissa: i128, scale: u32| mantissa * 10_i128.pow(common - scale);
    let distance = at_common(mantissa, scale) - at_common(own_mantissa, own_scale);
    if distance == 0 {
        return base + "8";
    }
    let unit = 10_u128.pow(common);
    let magnitude = distance.unsigned_abs();
    let digits = format!(
        "{:0whole$}{:0fraction$}",
        magnitude / unit,
        (magnitude % unit) * 10_u128.pow(DISTANCE_SCALE - common),
        whole = DISTANCE_WHOLE,
        fraction = DISTANCE_SCALE as usize,
    );
    if distance > 0 {
        return format!("{base}9{digits}");
    }
    let complement: String = digits
        .bytes()
        .map(|digit| char::from(b'0' + b'9' - digit))
        .collect();
    format!("{base}7{complement}")
}

/// The decimal `(mantissa, scale)` an `f64` in the `Decimal` range stands for:
/// its shortest decimal text, or its exact value from 2^53 on, where every
/// `f64` is whole.
fn f64_as_decimal(value: f64) -> (i128, u32) {
    let whole = value as i128;
    if whole.abs() >= F64_EXACT_WHOLE {
        return (whole, 0);
    }
    match value.to_string().parse::<Decimal>() {
        Ok(shortest) => {
            let shortest = shortest.normalize();
            (shortest.mantissa(), shortest.scale())
        }
        // The shortest text of an `f64` below 2^53 has at most 17 digits, and
        // the nearest one of a `Decimal` at most its 28 decimals.
        Err(_) => (whole, 0),
    }
}

/// Encode a value into its index key. `None` for a value no index entry
/// names: NULL, `NaN`, a container or a geometry.
///
/// This is the one rule of the index. Every writer, the UNIQUE judge and
/// every probe calls it with the value in its stored type. A JSON rendering
/// holds a decimal as text, so it names another key.
pub fn encode_index_value(value: &Value) -> Option<String> {
    match value {
        Value::Bool(b) => Some(encode_bool(*b)),
        Value::Integer(i) => Some(encode_i64(*i)),
        Value::Float(f) => encode_f64(*f),
        Value::Decimal(d) => encode_decimal(d),
        Value::String(text) | Value::Uuid(text) | Value::Ulid(text) => Some(encode_text(text)),
        Value::DateTime(at) | Value::NaiveDateTime(at) => Some(encode_text(&at.to_iso8601())),
        Value::Duration(d) => Some(encode_text(&d.to_string())),
        Value::Bytes(bytes) => Some(encode_text(&base64::Engine::encode(
            &base64::engine::general_purpose::STANDARD_NO_PAD,
            bytes,
        ))),
        _ => None,
    }
}

/// The value an index key names, as a client reads it in an error message.
/// Text this codec did not write is returned as it is.
pub fn display_encoded(encoded: &str) -> String {
    match encoded.split_once(':') {
        Some(("b", "1")) => "true".to_string(),
        Some(("b", "0")) => "false".to_string(),
        Some(("n", number)) => decode_number(number).unwrap_or_else(|| encoded.to_string()),
        Some(("s", text)) => decode_text(text).unwrap_or_else(|| encoded.to_string()),
        _ => encoded.to_string(),
    }
}

fn decode_text(text: &str) -> Option<String> {
    let mut chars = text.strip_suffix(TEXT_END)?.chars();
    let mut out = String::with_capacity(text.len());
    while let Some(c) = chars.next() {
        if c != TEXT_ESCAPE {
            out.push(c);
            continue;
        }
        out.push(match chars.next()? {
            '\u{1}' => '\u{0}',
            '\u{2}' => TEXT_END,
            '\u{3}' => TEXT_ESCAPE,
            _ => return None,
        });
    }
    Some(out)
}

fn decode_number(number: &str) -> Option<String> {
    let (hex, tie) = number.split_at_checked(16)?;
    let nearest = f64_of_ordered(u64::from_str_radix(hex, 16).ok()?);
    let (sign, digits) = tie.split_at_checked(1)?;
    if sign == "8" {
        // The text of an `f64` ends its digits early and fills with zeros. A
        // whole number of the `Decimal` range prints every digit.
        let whole = nearest as i128;
        let exact = whole.abs() >= F64_EXACT_WHOLE && whole.unsigned_abs() <= 1 << 96;
        return Some(if exact {
            whole.to_string()
        } else {
            nearest.to_string()
        });
    }
    let digits: String = match sign {
        "9" => digits.to_string(),
        "7" => digits
            .bytes()
            .map(|digit| char::from(b'0' + b'9' - digit))
            .collect(),
        _ => return None,
    };
    let (whole, fraction) = digits.split_at_checked(DISTANCE_WHOLE)?;
    let distance: Decimal = format!("{whole}.{}", fraction.trim_end_matches('0'))
        .parse()
        .ok()?;
    let distance = distance.normalize();
    // The `f64` nearest the largest `Decimal` lies outside its range, so the
    // sum runs on the mantissas.
    let (mantissa, scale) = f64_as_decimal(nearest);
    let common = scale.max(distance.scale());
    let at_common =
        |mantissa: i128, scale: u32| mantissa.checked_mul(10_i128.checked_pow(common - scale)?);
    let base = at_common(mantissa, scale)?;
    let distance = at_common(distance.mantissa(), distance.scale())?;
    let exact = if sign == "9" {
        base.checked_add(distance)?
    } else {
        base.checked_sub(distance)?
    };
    let exact = Decimal::try_from_i128_with_scale(exact, common).ok()?;
    Some(exact.normalize().to_string())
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

    fn decimal(text: &str) -> Decimal {
        text.parse().expect("decimal")
    }

    /// Every pair of values orders as its keys do with a `:{doc_id}` after
    /// them, as the table stores them.
    fn assert_key_order(ascending: &[(String, String)]) {
        for (at, (low, low_name)) in ascending.iter().enumerate() {
            for (high, high_name) in &ascending[at + 1..] {
                assert!(
                    format!("{low}:ffffffff") < format!("{high}:00000000"),
                    "{low_name:?} must sort below {high_name:?}"
                );
            }
        }
    }

    #[test]
    fn text_keys_order_as_the_text_with_the_doc_id_after_them() {
        let mut texts = [
            "",
            "\u{0}",
            "\u{1}",
            "\u{2}",
            "\u{3}",
            "Z",
            "a",
            "a\u{0}",
            "a\u{1}b",
            "a ",
            "a b",
            "a!",
            "a-1",
            "a1",
            "a:",
            "a:b",
            "aa",
            "a~",
            "b",
            "~",
            "\u{e1}",
            "\u{1f600}",
        ];
        texts.sort_unstable();
        let keys: Vec<(String, String)> = texts
            .iter()
            .map(|text| (encode_text(text), text.to_string()))
            .collect();
        assert_key_order(&keys);
        for (key, text) in &keys {
            assert_eq!(&display_encoded(key), text);
            assert!(!key.contains('\u{0}'));
        }
    }

    #[test]
    fn decimals_that_share_an_f64_keep_their_own_keys_in_order() {
        let ascending = [
            "-79228162514264337593543950335",
            "-1234567890.1234567899",
            "-1234567890.1234567891",
            "-0.0000000000000000000000000001",
            "0",
            "0.0000000000000000000000000001",
            "0.1",
            "0.1000000000000000000000000001",
            "1234567890.1234567889",
            "1234567890.1234567891",
            "1234567890.1234567899",
            "9007199254740992",
            "9007199254740992.5",
            "9007199254740993",
            "9223372036854775807",
            "9223372036854775807.5",
            "9223372036854775808",
            "79228162514264337593543950334",
            "79228162514264337593543950335",
        ];
        let keys: Vec<(String, String)> = ascending
            .iter()
            .map(|text| {
                (
                    encode_decimal(&decimal(text)).expect("key"),
                    text.to_string(),
                )
            })
            .collect();
        assert_key_order(&keys);
        for (key, text) in &keys {
            assert_eq!(&display_encoded(key), text);
        }
    }

    #[test]
    fn equal_numbers_of_every_type_share_one_key() {
        for (text, float, int) in [("2.00", 2.0, 2), ("-5.0", -5.0, -5), ("0.000", -0.0, 0)] {
            assert_eq!(encode_decimal(&decimal(text)), Some(encode_i64(int)));
            assert_eq!(encode_decimal(&decimal(text)), encode_f64(float));
        }
        assert_eq!(encode_decimal(&decimal("1.10")), encode_f64(1.1));
        for int in [(1i64 << 53) + 1, i64::MAX, i64::MIN] {
            assert_eq!(
                encode_decimal(&decimal(&format!("{int}.00"))),
                Some(encode_i64(int))
            );
        }
        assert_eq!(
            encode_decimal(&decimal(&u64::MAX.to_string())),
            Some(encode_u64(u64::MAX))
        );
    }

    #[test]
    fn a_value_no_entry_names_has_no_key() {
        for value in [Value::Null, Value::Array(vec![]), Value::Float(f64::NAN)] {
            assert_eq!(encode_index_value(&value), None, "{value:?}");
        }
        assert_eq!(display_encoded(&encode_bool(true)), "true");
        assert_eq!(display_encoded(&encode_i64(7)), "7");
        assert_eq!(display_encoded("plain"), "plain");
    }
}
