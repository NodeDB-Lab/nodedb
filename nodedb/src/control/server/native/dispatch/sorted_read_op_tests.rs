use super::*;

#[test]
fn each_read_opcode_names_its_read() {
    let fields = TextFields {
        index_name: Some("lb".into()),
        key: Some("p1".into()),
        top_k_count: Some(3),
        ..TextFields::default()
    };
    assert_eq!(
        sorted_read(OpCode::KvSortedIndexTopK, &fields).expect("top k"),
        ("lb".to_string(), SortedIndexRead::TopK { k: 3 })
    );
    assert_eq!(
        sorted_read(OpCode::KvSortedIndexScore, &fields)
            .expect("score")
            .1,
        SortedIndexRead::Score {
            primary_key: b"p1".to_vec()
        }
    );
    let no_key = TextFields {
        index_name: Some("lb".into()),
        ..TextFields::default()
    };
    assert!(sorted_read(OpCode::KvSortedIndexRank, &no_key).is_err());
    assert!(sorted_read(OpCode::KvSortedIndexCount, &no_key).is_ok());
}

/// Typed bounds encode as stored values of equal JSON form. `Null` is open.
#[test]
fn range_bounds_encode_as_stored_values() {
    use crate::engine::kv::sorted_index::value::encode_json;
    use nodedb_types::Value;

    let fields = TextFields {
        index_name: Some("lb".into()),
        score_min: Some(Value::Float(10.5)),
        score_max: Some(Value::Integer(11)),
        ..TextFields::default()
    };
    assert_eq!(
        sorted_read(OpCode::KvSortedIndexRange, &fields)
            .expect("range")
            .1,
        SortedIndexRead::Range {
            score_min: Some(encode_json(&serde_json::json!(10.5))),
            score_max: Some(encode_json(&serde_json::json!(11))),
        }
    );

    let open = TextFields {
        index_name: Some("lb".into()),
        score_min: Some(Value::Null),
        score_max: Some(Value::String("gold".into())),
        ..TextFields::default()
    };
    assert_eq!(
        sorted_read(OpCode::KvSortedIndexRange, &open)
            .expect("range")
            .1,
        SortedIndexRead::Range {
            score_min: None,
            score_max: Some(encode_json(&serde_json::json!("gold"))),
        }
    );
}
