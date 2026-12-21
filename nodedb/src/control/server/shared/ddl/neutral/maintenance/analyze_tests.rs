use super::parse_column_list;

#[test]
fn column_list_lowercases_bare_names() {
    assert_eq!(
        parse_column_list("ANALYZE metrics (Ts, VALUE)").expect("bare columns"),
        vec!["ts".to_string(), "value".to_string()]
    );
}

#[test]
fn column_list_preserves_quoted_case() {
    assert_eq!(
        parse_column_list("ANALYZE metrics (\"Ts\", \"MiXeD\")").expect("quoted columns"),
        vec!["Ts".to_string(), "MiXeD".to_string()]
    );
}

#[test]
fn no_column_list_yields_no_columns() {
    assert!(
        parse_column_list("ANALYZE metrics")
            .expect("no column list")
            .is_empty()
    );
}

#[test]
fn malformed_column_name_is_rejected() {
    assert!(parse_column_list("ANALYZE metrics (\"unterminated)").is_err());
}
