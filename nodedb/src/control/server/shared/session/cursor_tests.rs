use super::*;

fn test_addr(port: u16) -> std::net::SocketAddr {
    std::net::SocketAddr::from(([127, 0, 0, 1], port))
}

fn three_row_result() -> ShapedRows {
    let rows = ["a", "b", "c"]
        .into_iter()
        .map(|v| serde_json::Map::from_iter([("v".to_string(), serde_json::Value::from(v))]))
        .collect();
    ShapedRows::text_rows(vec!["v".to_string()], rows)
}

#[test]
fn fetch_cursor_saturates_count_near_usize_max() {
    let store = SessionStore::new();
    let addr = test_addr(4991);
    store.ensure_session(addr);
    store.declare_cursor(addr, "c".to_string(), three_row_result(), false, false);

    let (first, exhausted_first) = store.fetch_cursor(addr, "c", 1).unwrap();
    assert_eq!(first.rows.len(), 1);
    assert!(!exhausted_first);

    let (rest, exhausted_rest) = store.fetch_cursor(addr, "c", usize::MAX).unwrap();
    assert_eq!(rest.rows.len(), 2);
    assert!(exhausted_rest);
}

#[test]
fn move_cursor_forward_saturates_count_near_usize_max() {
    let store = SessionStore::new();
    let addr = test_addr(4992);
    store.ensure_session(addr);
    store.declare_cursor(addr, "c".to_string(), three_row_result(), false, false);

    assert_eq!(store.move_cursor(addr, "c", true, 1).unwrap(), 1);
    assert_eq!(store.move_cursor(addr, "c", true, usize::MAX).unwrap(), 2);

    let (remaining, exhausted) = store.fetch_cursor(addr, "c", 1).unwrap();
    assert!(remaining.rows.is_empty());
    assert!(exhausted);
}

fn row_values(shaped: &ShapedRows) -> Vec<&str> {
    shaped
        .rows
        .iter()
        .map(|row| match row.get("v") {
            Some(nodedb_types::Value::String(s)) => s.as_str(),
            _ => "",
        })
        .collect()
}

#[test]
fn scroll_cursor_fetch_prior_returns_preceding_row() {
    let store = SessionStore::new();
    let addr = test_addr(4993);
    store.ensure_session(addr);
    store.declare_cursor(addr, "k".to_string(), three_row_result(), true, false);

    let (first_two, _) = store.fetch_cursor(addr, "k", 2).unwrap();
    assert_eq!(row_values(&first_two), vec!["a", "b"]);

    // Cursor sits on "b"; FETCH PRIOR steps back to "a".
    let prior = store.fetch_cursor_backward(addr, "k", 1).unwrap();
    assert_eq!(row_values(&prior), vec!["a"]);

    // FETCH NEXT steps forward from "a" to "b".
    let (next, _) = store.fetch_cursor(addr, "k", 1).unwrap();
    assert_eq!(row_values(&next), vec!["b"]);

    // FETCH ALL exhausts remaining ("c") and moves past the last row.
    let rest = store.fetch_cursor_all(addr, "k").unwrap();
    assert_eq!(row_values(&rest), vec!["c"]);

    // From past-the-end, FETCH PRIOR returns the last row ("c").
    let last = store.fetch_cursor_backward(addr, "k", 1).unwrap();
    assert_eq!(row_values(&last), vec!["c"]);

    // From "c", FETCH BACKWARD 2 returns ["b", "a"].
    let back_two = store.fetch_cursor_backward(addr, "k", 2).unwrap();
    assert_eq!(row_values(&back_two), vec!["b", "a"]);

    // From "a", FETCH PRIOR moves before-first and returns no rows.
    let before_first = store.fetch_cursor_backward(addr, "k", 1).unwrap();
    assert!(before_first.rows.is_empty());
}
