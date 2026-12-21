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
