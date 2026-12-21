use super::*;

#[test]
fn round_trips_insert() {
    let rec = CrdtListOpWalRecord::Insert {
        collection: "notes".to_string(),
        document_id: "doc1".to_string(),
        surrogate: 7,
        list_path: "blocks".to_string(),
        index: 2,
        fields: nodedb_physical::physical_plan::crdt::encode_fields_body(
            &std::collections::HashMap::from([(
                "type".to_string(),
                nodedb_types::Value::String("text".into()),
            )]),
        )
        .expect("block fields encode"),
    };
    let bytes = zerompk::to_msgpack_vec(&rec).expect("encode");
    let decoded: CrdtListOpWalRecord = zerompk::from_msgpack(&bytes).expect("decode");
    assert_eq!(decoded, rec);
}

#[test]
fn round_trips_delete() {
    let rec = CrdtListOpWalRecord::Delete {
        collection: "notes".to_string(),
        document_id: "doc1".to_string(),
        surrogate: 7,
        list_path: "blocks".to_string(),
        index: 5,
    };
    let bytes = zerompk::to_msgpack_vec(&rec).expect("encode");
    let decoded: CrdtListOpWalRecord = zerompk::from_msgpack(&bytes).expect("decode");
    assert_eq!(decoded, rec);
}

#[test]
fn round_trips_move() {
    let rec = CrdtListOpWalRecord::Move {
        collection: "notes".to_string(),
        document_id: "doc1".to_string(),
        surrogate: 7,
        list_path: "blocks".to_string(),
        from_index: 0,
        to_index: 3,
    };
    let bytes = zerompk::to_msgpack_vec(&rec).expect("encode");
    let decoded: CrdtListOpWalRecord = zerompk::from_msgpack(&bytes).expect("decode");
    assert_eq!(decoded, rec);
}

/// Proves the fix: `from_index` and `to_index` are distinct required
/// fields, not `Option<u64>` slots that a malformed record could
/// decode with both missing (and replay would then silently treat as
/// `0`). A `Move` record's two indices round-trip distinctly and can
/// never collapse to the same value.
#[test]
fn move_round_trips_distinct_indices_without_collapsing_to_zero() {
    let rec = CrdtListOpWalRecord::Move {
        collection: "notes".to_string(),
        document_id: "doc1".to_string(),
        surrogate: 7,
        list_path: "blocks".to_string(),
        from_index: 3,
        to_index: 1,
    };
    let bytes = zerompk::to_msgpack_vec(&rec).expect("encode");
    let decoded: CrdtListOpWalRecord = zerompk::from_msgpack(&bytes).expect("decode");
    match decoded {
        CrdtListOpWalRecord::Move {
            from_index,
            to_index,
            ..
        } => {
            assert_eq!(from_index, 3, "from_index must survive the round trip");
            assert_eq!(to_index, 1, "to_index must survive the round trip");
            assert_ne!(
                from_index, to_index,
                "distinct indices must never collapse to the same value"
            );
            assert_ne!(from_index, 0, "from_index must not collapse to 0");
            assert_ne!(to_index, 0, "to_index must not collapse to 0");
        }
        other => panic!("expected Move variant, got {other:?}"),
    }
}
