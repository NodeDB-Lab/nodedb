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
