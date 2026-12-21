use super::{parse_ident_token, parse_stream_ident_token};

#[test]
fn generated_stream_identifiers_decode_without_losing_quoted_case() {
    assert_eq!(
        parse_stream_ident_token("\"orders_stream\"").expect("quoted stream"),
        "orders_stream"
    );
    assert_eq!(
        parse_ident_token("\"Analytics\"").expect("quoted group"),
        "Analytics"
    );
    assert!(parse_stream_ident_token("orders;DROP").is_err());
}
