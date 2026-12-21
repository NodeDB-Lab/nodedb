use super::*;

fn cols(names: &[&str]) -> Vec<(String, String)> {
    names
        .iter()
        .map(|name| (name.to_string(), "ASC".to_string()))
        .collect()
}

fn sqlstate_and_message(err: DdlError) -> (String, String) {
    (err.sqlstate, err.message)
}

#[test]
fn key_only() {
    let tail = parse_index_tail(" KEY player_id;", &cols(&["score"])).expect("parse");
    assert_eq!(tail.key_column, "player_id");
    assert_eq!(tail.window, WindowClause::none());
}

#[test]
fn daily_window_on_a_sort_column() {
    let tail = parse_index_tail(
        "key id window daily on updated_at",
        &cols(&["score", "updated_at"]),
    )
    .expect("parse");
    assert_eq!(tail.window.window_type, "daily");
    assert_eq!(tail.window.timestamp_column, "updated_at");
}

#[test]
fn quoted_mixed_case_timestamp_column_matches_its_sort_column() {
    let quoted = parse_ident_token("\"UpdatedAt\"").expect("ident");
    let tail = parse_index_tail(
        "KEY \"PlayerId\" WINDOW WEEKLY ON \"UpdatedAt\"",
        &cols(&["score", quoted.as_str()]),
    )
    .expect("parse");
    assert_eq!(
        tail.key_column,
        parse_ident_token("\"PlayerId\"").expect("ident")
    );
    assert_eq!(tail.window.timestamp_column, quoted);
}

#[test]
fn custom_window_accepts_millis_and_iso_8601() {
    let columns = cols(&["score", "ts"]);
    let tail = parse_index_tail(
        "KEY id WINDOW CUSTOM START '2026-01-01' END 1767312000000 ON ts",
        &columns,
    )
    .expect("parse");
    assert_eq!(tail.window.window_type, "custom");
    assert_eq!(tail.window.start_ms, 1_767_225_600_000);
    assert_eq!(tail.window.end_ms, 1_767_312_000_000);
    assert_eq!(tail.window.timestamp_column, "ts");

    let tail = parse_index_tail(
        "KEY id WINDOW CUSTOM ON ts START '2026-01-01T00:00:00Z' END '2026-03-31 12:00:00'",
        &columns,
    )
    .expect("parse");
    assert_eq!(tail.window.start_ms, 1_767_225_600_000);
    assert_eq!(tail.window.end_ms, 1_774_958_400_000);
}

#[test]
fn custom_window_refuses_a_bad_bound_and_names_it() {
    let err = parse_index_tail(
        "KEY id WINDOW CUSTOM START 'last tuesday' END 5 ON ts",
        &cols(&["ts"]),
    )
    .expect_err("bad bound");
    let (state, message) = sqlstate_and_message(err);
    assert_eq!(state, "42601");
    assert!(message.contains("'last tuesday'"), "{message}");
}

#[test]
fn custom_window_refuses_an_empty_or_inverted_range() {
    for clause in [
        "KEY id WINDOW CUSTOM START 10 END 10 ON ts",
        "KEY id WINDOW CUSTOM START '2026-03-31' END '2026-01-01' ON ts",
        "KEY id WINDOW CUSTOM START 10 ON ts",
        "KEY id WINDOW CUSTOM START 1 START 2 END 3 ON ts",
        "KEY id WINDOW CUSTOM START 1 END",
    ] {
        let err = parse_index_tail(clause, &cols(&["ts"])).expect_err(clause);
        assert_eq!(err.sqlstate, "42601", "{clause}");
    }
}

#[test]
fn window_timestamp_column_must_be_a_sort_column() {
    let err = parse_index_tail(
        "KEY player_id WINDOW DAILY ON updated_at",
        &cols(&["score"]),
    )
    .expect_err("not a sort column");
    let (state, message) = sqlstate_and_message(err);
    assert_eq!(state, "42601");
    assert!(message.contains("updated_at"), "{message}");
}

#[test]
fn unknown_window_type_or_trailing_text_is_refused() {
    for clause in [
        "KEY id WINDOW HOURLY ON ts",
        "KEY id WINDOW DAILY ON ts EXTRA",
        "KEY id EXTRA",
        "id",
        "KEY id; DROP",
    ] {
        let err = parse_index_tail(clause, &cols(&["ts"])).expect_err(clause);
        assert_eq!(err.sqlstate, "42601", "{clause}");
    }
}
