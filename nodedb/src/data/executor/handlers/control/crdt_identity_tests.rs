use std::collections::HashMap;

use super::*;

fn native(fields: &[(&str, Value)]) -> Vec<u8> {
    let map: HashMap<String, Value> = fields
        .iter()
        .map(|(k, v)| ((*k).to_string(), v.clone()))
        .collect();
    zerompk::to_msgpack_vec(&Value::Object(map)).expect("encode native body")
}

fn read(body: &[u8]) -> HashMap<String, Value> {
    match nodedb_types::object_msgpack::decode_object(body).expect("decode stored body") {
        Value::Object(fields) => fields,
        other => panic!("stored body must be an object, got {other:?}"),
    }
}

#[test]
fn a_native_body_without_the_column_gains_the_document_id() {
    let body = native(&[("email", Value::String("a@example.com".into()))]);
    let stored = carry_document_id(&body, "doc-1", "id").expect("native body");
    assert!(crate::data::executor::response_codec::is_native_row(
        &stored
    ));
    let fields = read(&stored);
    assert_eq!(fields.get("id"), Some(&Value::String("doc-1".into())));
    assert_eq!(
        fields.get("email"),
        Some(&Value::String("a@example.com".into()))
    );
}

#[test]
fn a_declared_key_gains_the_document_id_and_id_stays_absent() {
    let body = native(&[("body", Value::String("pen".into()))]);
    let fields = read(&carry_document_id(&body, "pen-1", "sku").expect("native body"));
    assert_eq!(fields.get("sku"), Some(&Value::String("pen-1".into())));
    assert_eq!(fields.get("id"), None);
}

#[test]
fn a_body_naming_its_own_id_is_unchanged() {
    let body = native(&[("id", Value::String("doc-1".into()))]);
    let stored = carry_document_id(&body, "doc-1", "id").expect("native body");
    assert!(matches!(stored, Cow::Borrowed(_)));
}

/// A body naming another identity is stored as the client wrote it.
#[test]
fn a_body_naming_another_id_keeps_the_clients_field() {
    let body = native(&[
        ("id", Value::String("client-id".into())),
        ("n", Value::Integer(5)),
    ]);
    let stored = carry_document_id(&body, "doc-1", "id").expect("native body");
    assert_eq!(stored.as_ref(), body.as_slice());
}

#[test]
fn a_plain_msgpack_map_gains_the_document_id() {
    let body = msgpack_scan::build_str_map(&[("email", "a@example.com")]);
    let stored = carry_document_id(&body, "doc-1", "id").expect("msgpack map");
    let value = nodedb_types::value_from_msgpack(&stored).expect("decode");
    let Value::Object(fields) = value else {
        panic!("object");
    };
    assert_eq!(fields.get("id"), Some(&Value::String("doc-1".into())));
}
