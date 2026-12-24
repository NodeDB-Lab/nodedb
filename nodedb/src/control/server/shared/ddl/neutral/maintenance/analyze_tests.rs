use super::parse_target;

fn target(sql: &str) -> Option<(String, Vec<String>)> {
    parse_target(sql).unwrap_or_else(|error| panic!("{sql:?}: {}", error.message))
}

fn named(name: &str, columns: &[&str]) -> Option<(String, Vec<String>)> {
    Some((
        name.to_string(),
        columns.iter().map(|column| column.to_string()).collect(),
    ))
}

#[test]
fn column_list_lowercases_bare_names() {
    assert_eq!(
        target("ANALYZE metrics (Ts, VALUE)"),
        named("metrics", &["ts", "value"])
    );
}

#[test]
fn column_list_preserves_quoted_case() {
    assert_eq!(
        target("ANALYZE metrics (\"Ts\", \"MiXeD\")"),
        named("metrics", &["Ts", "MiXeD"])
    );
}

#[test]
fn no_column_list_yields_no_columns() {
    assert_eq!(target("ANALYZE metrics"), named("metrics", &[]));
    assert_eq!(target("ANALYZE\nmetrics;"), named("metrics", &[]));
}

#[test]
fn column_list_needs_no_space_before_it() {
    assert_eq!(target("ANALYZE metrics(ts)"), named("metrics", &["ts"]));
}

/// A parser that reads the second word as required refuses the bare form.
#[test]
fn bare_statement_names_no_collection() {
    for sql in ["ANALYZE", "analyze", "ANALYZE;", " ANALYZE \n; "] {
        assert_eq!(target(sql), None, "{sql:?}");
    }
}

#[test]
fn malformed_target_is_rejected() {
    for sql in [
        "ANALYZE metrics (\"unterminated)",
        "ANALYZE metrics (ts",
        "ANALYZE metrics (ts) junk",
        "ANALYZE metrics junk",
        "ANALYZE (ts)",
    ] {
        assert!(parse_target(sql).is_err(), "{sql:?}");
    }
}
