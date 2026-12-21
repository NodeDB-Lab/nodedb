use super::*;

#[test]
fn auto_tier_parser_accepts_only_boolean_keywords() {
    assert!(parse_auto_tier("TRUE").expect("true parses"));
    assert!(!parse_auto_tier("false").expect("false parses"));
    for value in ["", "1", "yes", "TRUE trailing", " false "] {
        let error = parse_auto_tier(value).expect_err("invalid boolean rejects");
        assert_eq!(error.sqlstate, "42601", "{value}");
    }
}
