use super::super::encode::{decode_payload_to_json, encode};
use super::*;

#[test]
fn encode_vector_hits() {
    let hits = vec![
        VectorSearchHit {
            id: HybridFusionKey::for_surrogate(nodedb_types::Surrogate::new(1)),
            distance: 0.5,
            doc_id: None,
            body: None,
        },
        VectorSearchHit {
            id: HybridFusionKey::for_surrogate(nodedb_types::Surrogate::new(2)),
            distance: 0.8,
            doc_id: None,
            body: None,
        },
    ];
    let bytes = encode(&hits).unwrap();
    assert!(!bytes.is_empty());

    let json = decode_payload_to_json(&bytes);
    assert!(json.contains("\"id\""));
    assert!(json.contains("\"distance\""));
}

/// A `RowsPayload` transcodes to JSON with plain cells: a typed instant
/// renders as ISO-8601, an integer as a number, SQL NULL as `null`.
#[test]
fn rows_payload_cells_transcode_plain() {
    use nodedb_types::{NdbDateTime, Value};

    let payload = RowsPayload {
        columns: vec!["id".into(), "n".into(), "at".into(), "gone".into()],
        rows: vec![vec![
            NativeCell(Value::String("r1".into())),
            NativeCell(Value::Integer(7)),
            NativeCell(Value::NaiveDateTime(NdbDateTime::from_micros(
                1_583_402_400_000_000,
            ))),
            NativeCell(Value::Null),
        ]],
    };
    let bytes = zerompk::to_msgpack_vec(&payload).unwrap();
    let json = decode_payload_to_json(&bytes);
    assert_eq!(
        json,
        "{\"columns\":[\"id\",\"n\",\"at\",\"gone\"],\"rows\":[[\"r1\",7,\"2020-03-05T10:00:00.000000Z\",null]]}"
    );

    let back: RowsPayload = zerompk::from_msgpack(&bytes).unwrap();
    assert_eq!(back.columns, payload.columns);
    assert_eq!(back.rows, payload.rows);
}

#[test]
fn encode_hybrid_hit_with_optional_body() {
    use nodedb_types::Value;

    let body = nodedb_types::value_to_msgpack(&Value::Object(
        [("title".to_string(), Value::String("alpha".into()))]
            .into_iter()
            .collect(),
    ))
    .unwrap();
    let hits = vec![
        HybridSearchHit {
            doc_id: "00000001",
            score_field: "score",
            rrf_score: 0.5,
            vector_rank: Some(0),
            text_rank: Some(1),
            body: Some(body.clone()),
        },
        HybridSearchHit {
            doc_id: "__local_2",
            score_field: "score",
            rrf_score: 0.25,
            vector_rank: Some(1),
            text_rank: None,
            body: None,
        },
    ];
    let encoded = encode(&hits).unwrap();
    let Value::Array(rows) = nodedb_types::value_from_msgpack(&encoded).unwrap() else {
        panic!("expected msgpack array");
    };
    assert_eq!(rows.len(), 2);
    let Value::Object(first) = &rows[0] else {
        panic!("expected object");
    };
    assert_eq!(first.get("body"), Some(&Value::Bytes(body)));
    assert_eq!(first.get("score"), Some(&Value::Float(0.5)));
    let Value::Object(second) = &rows[1] else {
        panic!("expected object");
    };
    assert!(!second.contains_key("body"));
}

#[test]
fn neighbor_and_subgraph_omit_optional_id_and_default_weight() {
    let simple_json = decode_payload_to_json(
        &encode(&NeighborEntry {
            label: "KNOWS",
            node: "bob",
            id: None,
        })
        .unwrap(),
    );
    assert_eq!(simple_json, "{\"label\":\"KNOWS\",\"node\":\"bob\"}");

    let parallel_json = decode_payload_to_json(
        &encode(&NeighborEntry {
            label: "BUYS",
            node: "bob",
            id: Some("p1"),
        })
        .unwrap(),
    );
    assert_eq!(
        parallel_json,
        "{\"label\":\"BUYS\",\"node\":\"bob\",\"id\":\"p1\"}"
    );

    let multi_json = decode_payload_to_json(
        &encode(&NeighborMultiEntry {
            src: "alice",
            label: "BUYS",
            node: "bob",
            id: Some("p1"),
            properties: None,
            weight: Some(2.5),
        })
        .unwrap(),
    );
    assert!(multi_json.contains("\"id\":\"p1\""), "{multi_json}");
    assert!(multi_json.contains("\"weight\":2.5"), "{multi_json}");

    let sub_json = decode_payload_to_json(
        &encode(&SubgraphEdge {
            src: "alice",
            label: "BUYS",
            dst: "bob",
            id: Some("p1"),
        })
        .unwrap(),
    );
    assert_eq!(
        sub_json,
        "{\"src\":\"alice\",\"label\":\"BUYS\",\"dst\":\"bob\",\"id\":\"p1\"}"
    );
}
