use super::*;
use nodedb_types::Value;

fn decode(bytes: &[u8]) -> Value {
    assert_eq!(
        nodedb_types::ObjectView::new(bytes)
            .expect("object")
            .format(),
        nodedb_types::ObjectFormat::Native,
        "properties store as a native object"
    );
    nodedb_types::decode_object(bytes).expect("native object")
}

#[test]
fn quoted_json_object_stores_a_native_object() {
    let bytes = properties_to_msgpack(GraphProperties::Quoted(
        r#"{"weight": 2.5, "kind": "road"}"#.into(),
    ))
    .expect("encode");
    let Value::Object(fields) = decode(&bytes) else {
        panic!("properties must decode as a map");
    };
    assert_eq!(fields.get("weight"), Some(&Value::Float(2.5)));
    assert_eq!(fields.get("kind"), Some(&Value::String("road".into())));
    assert_eq!(
        nodedb_graph::csr::weights::extract_weight_from_properties(&bytes),
        2.5
    );
}

#[test]
fn object_literal_stores_a_native_object() {
    let bytes = properties_to_msgpack(GraphProperties::Object("{weight: 4, owner: 'x'}".into()))
        .expect("encode");
    let Value::Object(fields) = decode(&bytes) else {
        panic!("properties must decode as a map");
    };
    assert_eq!(fields.get("owner"), Some(&Value::String("x".into())));
    assert_eq!(
        nodedb_graph::csr::weights::extract_weight_from_properties(&bytes),
        4.0
    );
}

#[test]
fn absent_properties_store_nothing() {
    assert!(
        properties_to_msgpack(GraphProperties::None)
            .expect("encode")
            .is_empty()
    );
}

#[test]
fn an_object_token_without_an_opening_brace_is_an_internal_error() {
    assert!(properties_to_msgpack(GraphProperties::Object("weight: 4".into())).is_err());
}

#[test]
fn quoted_non_object_is_rejected() {
    assert!(properties_to_msgpack(GraphProperties::Quoted("[1, 2]".into())).is_err());
    assert!(properties_to_msgpack(GraphProperties::Quoted("not json".into())).is_err());
}

#[test]
fn weight_clause_injects_weight_and_rejects_conflict_or_non_finite() {
    let bytes =
        properties_and_weight_to_msgpack(GraphProperties::Object("{price: 10}".into()), Some(2.25))
            .expect("encode with WEIGHT");
    assert_eq!(
        nodedb_graph::csr::weights::extract_weight_from_properties(&bytes),
        2.25
    );
    assert!(
        properties_and_weight_to_msgpack(GraphProperties::Object("{weight: 1}".into()), Some(2.0),)
            .is_err()
    );
    assert!(properties_and_weight_to_msgpack(GraphProperties::None, Some(f64::NAN)).is_err());
    assert!(properties_and_weight_to_msgpack(GraphProperties::None, Some(f64::INFINITY)).is_err());
    assert!(validate_edge_id_clause("").is_ok());
    assert!(validate_edge_id_clause("purchase-001").is_ok());
    assert!(validate_edge_id_clause("bad\0id").is_err());
    assert!(validate_node_id_clause("FROM", "node-1").is_ok());
    assert!(validate_node_id_clause("FROM", "bad\0src").is_err());
    assert!(validate_node_id_clause("TO", "bad\0dst").is_err());
}
