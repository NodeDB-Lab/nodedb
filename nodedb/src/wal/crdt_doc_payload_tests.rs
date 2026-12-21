use super::*;

#[test]
fn round_trips_upsert() {
    let rec = CrdtDocOpWalRecord::Upsert {
        collection: "users".to_string(),
        document_id: "u1".to_string(),
        surrogate: 42,
        fields: nodedb_physical::physical_plan::encode_fields_body(
            &std::collections::HashMap::from([
                ("a".to_string(), nodedb_types::Value::Integer(1)),
                (
                    "b".to_string(),
                    nodedb_types::Value::Decimal("12.50".parse().expect("decimal literal")),
                ),
            ]),
        )
        .expect("fields body encodes"),
        partial: false,
        valid_time: nodedb_physical::physical_plan::ValidTimeChange {
            from_ms: Some(100),
            until_ms: None,
        },
    };
    let bytes = zerompk::to_msgpack_vec(&rec).expect("encode");
    let decoded: CrdtDocOpWalRecord = zerompk::from_msgpack(&bytes).expect("decode");
    assert_eq!(decoded, rec);
}

#[test]
fn round_trips_truncate() {
    let rec = CrdtDocOpWalRecord::Truncate {
        collection: "users".to_string(),
        declared_primary_key: Some("email".to_string()),
    };
    let bytes = zerompk::to_msgpack_vec(&rec).expect("encode");
    let decoded: CrdtDocOpWalRecord = zerompk::from_msgpack(&bytes).expect("decode");
    assert_eq!(decoded, rec);
}

#[test]
fn round_trips_delete() {
    let rec = CrdtDocOpWalRecord::Delete {
        collection: "users".to_string(),
        document_id: "u1".to_string(),
        surrogate: 7,
    };
    let bytes = zerompk::to_msgpack_vec(&rec).expect("encode");
    let decoded: CrdtDocOpWalRecord = zerompk::from_msgpack(&bytes).expect("decode");
    assert_eq!(decoded, rec);
}

#[test]
fn round_trips_delete_many() {
    let rec = CrdtDocOpWalRecord::DeleteMany {
        collection: "users".to_string(),
        targets: vec![("u1".to_string(), 7), ("u2".to_string(), 8)],
    };
    let bytes = zerompk::to_msgpack_vec(&rec).expect("encode");
    let decoded: CrdtDocOpWalRecord = zerompk::from_msgpack(&bytes).expect("decode");
    assert_eq!(decoded, rec);
}
