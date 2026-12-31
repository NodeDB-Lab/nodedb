use super::*;

fn row(id: &str, valid: (i64, i64)) -> StampedRow {
    StampedRow {
        id: id.into(),
        data: nodedb_types::json_to_msgpack(&serde_json::json!({"n": 1})).expect("body"),
        valid_from_ms: valid.0,
        valid_until_ms: valid.1,
        crdt_bytes: Vec::new(),
    }
}

#[test]
fn stamped_rows_round_trip_with_their_bounds() {
    let rows = vec![row("a", (100, 200)), row("b", (i64::MIN, i64::MAX))];
    let bytes = encode_stamped_document_rows(&rows);
    assert_eq!(scan_stamped_rows(&bytes).expect("split"), rows);
}

#[test]
fn an_envelope_with_no_bound_is_refused() {
    let unstamped = super::super::raw::encode_raw_document_rows(&[(
        "a".to_string(),
        nodedb_types::json_to_msgpack(&serde_json::json!({"n": 1})).expect("body"),
    )])
    .expect("encode");
    assert!(scan_stamped_rows(&unstamped).is_err());
}

#[test]
fn an_empty_payload_holds_no_row() {
    assert!(scan_stamped_rows(&[]).expect("split").is_empty());
}

#[test]
fn stamped_row_round_trips_optional_crdt_bytes() {
    let mut r = row("c", (10, 20));
    r.crdt_bytes = vec![1, 2, 3, 4];
    let bytes = encode_stamped_document_rows(&[r.clone()]);
    assert_eq!(scan_stamped_rows(&bytes).expect("split"), vec![r]);
}
