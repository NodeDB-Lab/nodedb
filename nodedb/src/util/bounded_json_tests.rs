use super::*;

#[test]
fn maximum_depth_is_accepted() {
    let mut json = "[".repeat(MAX_JSON_DEPTH);
    json.push('0');
    json.push_str(&"]".repeat(MAX_JSON_DEPTH));
    assert!(from_str::<serde_json::Value>(&json).is_ok());
}

#[test]
fn depth_above_limit_is_rejected() {
    let mut json = "[".repeat(MAX_JSON_DEPTH + 1);
    json.push('0');
    json.push_str(&"]".repeat(MAX_JSON_DEPTH + 1));
    assert!(from_str::<serde_json::Value>(&json).is_err());
}

#[test]
fn brackets_and_escaped_quotes_inside_strings_are_opaque() {
    let json = r#"{"value":"[{\"not a container\"}]"}"#;
    assert!(from_str::<serde_json::Value>(json).is_ok());
}

#[test]
fn utf8_and_even_backslash_escape_parity_are_preserved() {
    let json = r#"{"text":"雪\\","array":[]}"#;
    let value = from_str::<serde_json::Value>(json).expect("valid bounded JSON");
    assert_eq!(value["text"], "雪\\");
    assert!(from_slice::<serde_json::Value>(&[b'"', 0xff, b'"']).is_err());
}

#[test]
fn malformed_structure_is_rejected_before_json_parse() {
    for json in [
        b"{]".as_slice(),
        b"{\"a\": 1".as_slice(),
        b"\"unterminated".as_slice(),
    ] {
        assert!(from_slice::<serde_json::Value>(json).is_err());
    }
}

#[test]
fn byte_limit_is_enforced_before_decode() {
    assert!(from_slice_with_limits::<serde_json::Value>(b"[]", 1, MAX_JSON_DEPTH).is_err());
    assert!(from_slice_with_limits::<serde_json::Value>(b"[]", 2, MAX_JSON_DEPTH).is_ok());
}
