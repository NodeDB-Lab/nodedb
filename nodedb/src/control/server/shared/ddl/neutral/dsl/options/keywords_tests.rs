use super::super::lex::tokenize;
use super::*;

const SPECS: &[OptionSpec] = &[
    OptionSpec::uint("DIM"),
    OptionSpec::ident("METRIC"),
    OptionSpec::quoted("ANALYZER"),
    OptionSpec::boolean("FUZZY"),
];

fn parse(sql: &str) -> Result<ParsedOptions, DdlError> {
    parse_options(&tokenize(sql).expect("tokenize"), SPECS, "TEST")
}

#[test]
fn reads_each_declared_kind() {
    let opts = parse("DIM 4 METRIC cosine ANALYZER 'english' FUZZY true").unwrap();
    assert_eq!(opts.uint("DIM"), Some(4));
    assert_eq!(opts.text("METRIC"), Some("cosine"));
    assert_eq!(opts.text("ANALYZER"), Some("english"));
    assert_eq!(opts.boolean("FUZZY"), Some(true));
}

#[test]
fn omitted_options_are_absent_not_defaulted() {
    let opts = parse("METRIC cosine").unwrap();
    assert!(!opts.has("DIM"));
    assert_eq!(opts.uint("DIM"), None);
}

#[test]
fn unrecognized_keyword_is_rejected() {
    let err = parse("WITH ( DIM = 4 )").unwrap_err();
    assert!(err.message.contains("unrecognized option 'WITH'"));
}

#[test]
fn structural_token_is_rejected() {
    let err = parse("DIM 4 = 5").unwrap_err();
    assert!(err.message.contains("unexpected '='"));
}

#[test]
fn non_numeric_uint_is_rejected() {
    let err = parse("DIM three").unwrap_err();
    assert_eq!(err.sqlstate, "22023");
    assert!(err.message.contains("DIM"));
}

#[test]
fn missing_value_is_rejected() {
    assert!(parse("METRIC cosine DIM").is_err());
}

#[test]
fn duplicate_option_is_rejected() {
    assert!(parse("DIM 4 DIM 8").is_err());
}

#[test]
fn unquoted_string_option_is_rejected() {
    assert!(parse("ANALYZER english").is_err());
}

#[test]
fn non_boolean_is_rejected() {
    assert!(parse("FUZZY yes").is_err());
}

#[test]
fn closed_set_accepts_case_insensitively() {
    assert_eq!(
        closed_set("COSINE", &["cosine", "l2"], "metric", "TEST").unwrap(),
        "cosine"
    );
}

#[test]
fn closed_set_rejects_outsiders() {
    assert!(closed_set("euclidian", &["cosine", "l2"], "metric", "TEST").is_err());
}
