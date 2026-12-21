use super::*;
use nodedb_graph::csr::extract_weight_from_properties;

/// Build a standard-msgpack map document from string/number fields, mirroring
/// the on-wire shape produced by the DML `row_to_msgpack` writer.
fn doc(fields: &[(&str, rmpv::Value)]) -> Vec<u8> {
    let map = rmpv::Value::Map(
        fields
            .iter()
            .map(|(k, v)| (rmpv::Value::String((*k).into()), v.clone()))
            .collect(),
    );
    let mut buf = Vec::new();
    rmpv::encode::write_value(&mut buf, &map).expect("encode test doc");
    buf
}

#[test]
fn non_edge_doc_is_skipped() {
    let v = doc(&[("name", rmpv::Value::String("alice".into()))]);
    assert!(extract_edge("people", 1, &v).is_none());
}

#[test]
fn missing_to_is_skipped() {
    let v = doc(&[("_from", rmpv::Value::String("a".into()))]);
    assert!(extract_edge("e", 1, &v).is_none());
}

#[test]
fn basic_edge_defaults_label_and_no_weight() {
    let v = doc(&[
        ("_from", rmpv::Value::String("a".into())),
        ("_to", rmpv::Value::String("b".into())),
    ]);
    let e = extract_edge("links", 1, &v).expect("edge");
    assert_eq!(e.src, "a");
    assert_eq!(e.dst, "b");
    assert_eq!(e.label, "edge");
    assert!(e.weight.is_none());
}

#[test]
fn typed_weighted_edge() {
    let v = doc(&[
        ("_from", rmpv::Value::String("a".into())),
        ("_to", rmpv::Value::String("b".into())),
        ("_type", rmpv::Value::String("ROAD".into())),
        ("weight", rmpv::Value::F64(5.0)),
    ]);
    let e = extract_edge("links", 1, &v).expect("edge");
    assert_eq!(e.label, "ROAD");
    assert_eq!(e.weight, Some(5.0));
}

#[test]
fn weight_properties_round_trip_through_extractor() {
    let props = weight_properties(7.5).expect("encode");
    assert_eq!(extract_weight_from_properties(&props), 7.5);
}

#[test]
fn empty_properties_default_to_unit_weight() {
    assert_eq!(extract_weight_from_properties(&[]), 1.0);
}

/// A native document put stores a native tagged body. Its edge fields
/// read as a plain map's do, and a Decimal weight is a weight.
#[test]
fn a_native_body_carries_its_edge() {
    use nodedb_types::Value;
    let body = zerompk::to_msgpack_vec(&Value::Object(std::collections::HashMap::from([
        ("_from".to_string(), Value::String("a".into())),
        ("_to".to_string(), Value::String("b".into())),
        ("_type".to_string(), Value::String("ROAD".into())),
        (
            "weight".to_string(),
            Value::Decimal("12.50".parse().expect("decimal")),
        ),
    ])))
    .expect("encode native body");
    let e = extract_edge("links", 1, &body).expect("edge");
    assert_eq!((e.src.as_str(), e.dst.as_str()), ("a", "b"));
    assert_eq!(e.label, "ROAD");
    assert_eq!(e.weight, Some(12.5));
}

#[test]
fn label_default_matches_insert_default() {
    assert_eq!(resolve_edge_label(None), "edge");
    assert_eq!(resolve_edge_label(Some("ROAD")), "ROAD");
}

#[test]
fn implicit_edge_id_is_per_surrogate_and_deterministic() {
    assert_eq!(implicit_edge_id(7), implicit_edge_id(7));
    assert_ne!(implicit_edge_id(7), implicit_edge_id(8));
    assert!(implicit_edge_id(7).starts_with(IMPLICIT_EDGE_ID_PREFIX));
    assert!(nodedb_types::id::validate_edge_id(&implicit_edge_id(u32::MAX)).is_ok());
}

#[test]
fn extracted_edge_carries_the_owning_document_id() {
    let v = doc(&[
        ("_from", rmpv::Value::String("a".into())),
        ("_to", rmpv::Value::String("b".into())),
    ]);
    let first = extract_edge("links", 1, &v).expect("edge");
    let second = extract_edge("links", 2, &v).expect("edge");
    assert_eq!(first.edge_id, implicit_edge_id(1));
    assert_ne!(first.edge_id, second.edge_id);
}

#[test]
fn integer_weight_is_carried() {
    let v = doc(&[
        ("_from", rmpv::Value::String("a".into())),
        ("_to", rmpv::Value::String("b".into())),
        ("weight", rmpv::Value::Integer(3.into())),
    ]);
    let e = extract_edge("links", 1, &v).expect("edge");
    assert_eq!(e.weight, Some(3.0));
    let props = weight_properties(e.weight.unwrap()).expect("encode");
    assert_eq!(extract_weight_from_properties(&props), 3.0);
}

#[test]
fn an_unbound_surrogate_extracts_no_edge() {
    let v = doc(&[
        ("_from", rmpv::Value::String("a".into())),
        ("_to", rmpv::Value::String("b".into())),
    ]);
    assert!(extract_edge("links", 0, &v).is_none());
}

#[test]
fn the_document_edge_prefix_is_reserved() {
    assert!(is_reserved_edge_id(&implicit_edge_id(7)));
    assert!(is_reserved_edge_id("_doc:anything"));
    assert!(!is_reserved_edge_id("doc:1"));
    assert!(!is_reserved_edge_id(""));
}
