use super::parse_payload;

#[test]
fn plain_quoted() {
    assert_eq!(parse_payload("'hello'").unwrap(), "hello");
}

#[test]
fn escaped_quote_unescaped() {
    assert_eq!(parse_payload("'it''s'").unwrap(), "it's");
    assert_eq!(parse_payload("''''").unwrap(), "'");
}

#[test]
fn quoted_utf8_and_doubled_quotes_are_exact() {
    assert_eq!(parse_payload("'café 東京'").unwrap(), "café 東京");
    assert_eq!(parse_payload("'東京''駅'").unwrap(), "東京'駅");
}

#[test]
fn empty_quoted_is_empty_string() {
    assert_eq!(parse_payload("''").unwrap(), "");
}

#[test]
fn bare_payload_passes_through() {
    assert_eq!(parse_payload("{\"k\":1}").unwrap(), "{\"k\":1}");
}

#[test]
fn unterminated_rejected() {
    assert!(parse_payload("'oops").is_err());
}

#[test]
fn empty_input_rejected() {
    assert!(parse_payload("").is_err());
}

#[test]
fn trailing_tokens_after_close_rejected() {
    assert!(parse_payload("'a' junk").is_err());
}
