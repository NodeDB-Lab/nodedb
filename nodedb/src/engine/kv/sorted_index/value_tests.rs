use super::*;
use serde_json::json;

fn complement(bytes: &[u8]) -> Vec<u8> {
    bytes.iter().map(|b| !b).collect()
}

/// Values in ascending sort order.
fn ascending() -> Vec<serde_json::Value> {
    vec![
        json!(null),
        json!(false),
        json!(true),
        json!(i64::MIN),
        json!(-10.5),
        json!(-1),
        json!(0),
        json!(10),
        json!(10.5),
        json!(11),
        json!(11.5),
        json!(i64::MAX),
        json!(u64::MAX),
        json!(1e300),
        json!(""),
        json!("\u{0}"),
        json!("\u{0}a"),
        json!("a"),
        json!("a\u{0}"),
        json!("a\u{0}\u{0}"),
        json!("a\u{1}"),
        json!("aa"),
        json!("b"),
        json!([1]),
        json!({"k": 1}),
    ]
}

#[test]
fn byte_order_matches_sort_order() {
    let encoded: Vec<Vec<u8>> = ascending().iter().map(encode_json).collect();
    for pair in encoded.windows(2) {
        assert!(
            pair[0] < pair[1],
            "{:?} must sort below {:?}",
            pair[0],
            pair[1]
        );
    }
}

#[test]
fn complemented_byte_order_is_reversed() {
    let encoded: Vec<Vec<u8>> = ascending().iter().map(encode_json).collect();
    for pair in encoded.windows(2) {
        assert!(complement(&pair[0]) > complement(&pair[1]));
    }
}

#[test]
fn no_value_is_a_prefix_of_another() {
    let encoded: Vec<Vec<u8>> = ascending().iter().map(encode_json).collect();
    for a in &encoded {
        for b in &encoded {
            if a != b {
                assert!(!b.starts_with(a), "{a:?} is a prefix of {b:?}");
            }
        }
    }
}

#[test]
fn encoded_len_finds_the_end_of_each_value_plain_and_complemented() {
    for value in ascending() {
        let encoded = encode_json(&value);
        let mut followed = encoded.clone();
        followed.extend_from_slice(&encode_text("next"));
        assert_eq!(encoded_len(&followed, 0), Some(encoded.len()), "{value}");

        let mut flipped = complement(&encoded);
        flipped.extend_from_slice(&encode_int(7));
        assert_eq!(encoded_len(&flipped, 0xFF), Some(encoded.len()), "{value}");
    }
}

#[test]
fn leading_bytes_stay_at_or_below_the_bound() {
    for value in ascending() {
        let encoded = encode_json(&value);
        assert!(encoded[0] <= MAX_LEADING_BYTE);
        assert!(!encoded[0] <= MAX_LEADING_BYTE);
    }
}

#[test]
fn decode_reads_back_each_type() {
    assert_eq!(decode(&encode_json(&json!(null))), Some(SortValue::Null));
    assert_eq!(
        decode(&encode_json(&json!(true))),
        Some(SortValue::Bool(true))
    );
    assert_eq!(
        decode(&encode_json(&json!(11))),
        Some(SortValue::Number(SortNumber::Whole(11)))
    );
    assert_eq!(
        decode(&encode_json(&json!(10.5))),
        Some(SortValue::Number(SortNumber::Float(10.5)))
    );
    assert_eq!(
        decode(&encode_text("a\u{0}b")),
        Some(SortValue::Text(Cow::Owned("a\u{0}b".into())))
    );
    assert_eq!(
        decode(&encode_json(&json!([1]))),
        Some(SortValue::Json(Cow::Borrowed("[1]")))
    );
}

#[test]
fn decode_refuses_truncated_or_trailing_bytes() {
    let text = encode_text("abc");
    assert_eq!(decode(&text[..text.len() - 1]), None);
    let mut trailing = encode_int(1);
    trailing.push(0);
    assert_eq!(decode(&trailing), None);
    assert_eq!(decode(b""), None);
    assert_eq!(decode(&[0x7F]), None);
}

#[test]
fn encode_value_orders_decimals_numerically_with_integers_and_floats() {
    use nodedb_types::{NdbDateTime, NdbDuration, Value};
    use rust_decimal::Decimal;

    let dec = |s: &str| Value::Decimal(s.parse::<Decimal>().expect("decimal"));
    assert_eq!(encode_value(&dec("9.00")), encode_int(9));
    assert_eq!(encode_value(&dec("10.50")), encode_float(10.5));
    assert_eq!(
        encode_value(&Value::Decimal(Decimal::from(u64::MAX))),
        encode_json(&json!(u64::MAX))
    );

    let ordered = [
        dec("-100.00"),
        dec("-9.50"),
        dec("0.00"),
        dec("9.00"),
        dec("9.99"),
        dec("10.00"),
        dec("10.50"),
        dec("100.00"),
        dec("123456789012345678.95"),
        Value::Integer(123_456_789_012_345_679),
    ];
    let encoded: Vec<Vec<u8>> = ordered.iter().map(encode_value).collect();
    for pair in encoded.windows(2) {
        assert!(
            pair[0] < pair[1],
            "{:?} must sort below {:?}",
            pair[0],
            pair[1]
        );
    }

    let d1 = encode_value(&Value::Duration(NdbDuration::from_micros(
        2 * 3_600_000_000,
    )));
    let d2 = encode_value(&Value::Duration(NdbDuration::from_micros(
        24 * 3_600_000_000,
    )));
    assert!(d1 < d2);

    let t1 = encode_value(&Value::NaiveDateTime(
        NdbDateTime::parse("2024-01-01T00:00:00").expect("t1"),
    ));
    let t2 = encode_value(&Value::NaiveDateTime(
        NdbDateTime::parse("2024-01-02T00:00:00").expect("t2"),
    ));
    assert!(t1 < t2);
}
