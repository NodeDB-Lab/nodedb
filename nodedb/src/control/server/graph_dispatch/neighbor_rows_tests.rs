use super::*;

fn encode(rows: serde_json::Value) -> Vec<u8> {
    nodedb_types::json_msgpack::json_to_msgpack(&rows).expect("encode rows")
}

fn row(src: &str, label: &str, node: &str) -> NeighborRow {
    NeighborRow {
        src: src.into(),
        label: label.into(),
        node: node.into(),
        id: String::new(),
        properties: None,
        weight: None,
    }
}

#[test]
fn well_formed_rows_decode_with_optional_label_id_and_weight() {
    let rows = decode_neighbor_rows(&encode(serde_json::json!([
        {"src": "a", "label": "K", "node": "b", "id": "e1", "weight": 2.5},
        {"src": "b", "node": "c"},
    ])))
    .unwrap();
    assert_eq!(
        rows,
        vec![
            NeighborRow {
                id: "e1".into(),
                weight: Some(2.5),
                ..row("a", "K", "b")
            },
            row("b", "", "c")
        ]
    );
    assert_eq!(rows[0].edge_weight(), 2.5);
    assert_eq!(rows[1].edge_weight(), 1.0);
}

/// A row as a hop writes it, its properties the stored image as `bin`.
fn row_with_image(node: &str, image: Option<Vec<u8>>) -> Value {
    let mut fields = HashMap::from([
        ("src".to_string(), Value::String("a".into())),
        ("label".to_string(), Value::String("K".into())),
        ("node".to_string(), Value::String(node.into())),
    ]);
    if let Some(image) = image {
        fields.insert("properties".to_string(), Value::Bytes(image));
    }
    Value::Object(fields)
}

#[test]
fn properties_decode_as_a_typed_map() {
    let price = Value::Decimal("12.50".parse().expect("decimal"));
    let image = nodedb_graph::encode_edge_properties(HashMap::from([
        ("score".to_string(), Value::Integer(9)),
        ("price".to_string(), price.clone()),
    ]))
    .expect("encode properties");
    let payload = nodedb_types::json_msgpack::value_to_msgpack(&Value::Array(vec![
        row_with_image("b", Some(image)),
        row_with_image("c", None),
        row_with_image("d", Some(Vec::new())),
    ]))
    .expect("encode rows");
    let rows = decode_neighbor_rows(&payload).unwrap();
    let properties = rows[0]
        .properties
        .as_ref()
        .expect("first row has properties");
    assert_eq!(properties.get("score"), Some(&Value::Integer(9)));
    assert_eq!(properties.get("price"), Some(&price));
    assert_eq!(rows[1].properties, None);
    assert_eq!(
        rows[2].properties,
        Some(HashMap::new()),
        "an empty image is {{}}"
    );
}

#[test]
fn an_undecodable_property_image_names_the_edge() {
    let payload =
        nodedb_types::json_msgpack::value_to_msgpack(&Value::Array(vec![row_with_image(
            "b",
            Some(vec![0x92, 0x01]),
        )]))
        .expect("encode rows");
    match decode_neighbor_rows(&payload) {
        Err(crate::Error::Codec { detail }) => {
            assert!(detail.contains("(a)-[K]->(b)"), "{detail}");
        }
        other => panic!("expected a codec error, got {other:?}"),
    }
}

#[test]
fn a_payload_that_is_not_an_array_is_a_codec_error() {
    assert!(matches!(
        decode_neighbor_rows(&encode(serde_json::json!({"src": "a"}))),
        Err(crate::Error::Codec { .. })
    ));
}

#[test]
fn a_malformed_row_is_a_codec_error_naming_the_row() {
    for rows in [
        serde_json::json!([{"src": "a", "node": "b"}, {"src": "a"}]),
        serde_json::json!([{"src": "a", "node": "b"}, {"src": "a", "node": "c", "label": 3}]),
        serde_json::json!([{"src": "a", "node": "b"}, {"src": "a", "node": "c", "properties": [1]}]),
        serde_json::json!([{"src": "a", "node": "b"}, "row"]),
    ] {
        match decode_neighbor_rows(&encode(rows)) {
            Err(crate::Error::Codec { detail }) => {
                assert!(detail.contains("row 1"), "{detail}");
            }
            other => panic!("expected a codec error, got {other:?}"),
        }
    }
}

#[test]
fn an_empty_node_id_is_a_codec_error() {
    assert!(matches!(
        decode_neighbor_rows(&encode(serde_json::json!([{"src": "", "node": "b"}]))),
        Err(crate::Error::Codec { .. })
    ));
}

#[test]
fn an_empty_payload_is_no_neighbors() {
    assert!(decode_neighbor_rows(&[]).unwrap().is_empty());
}
