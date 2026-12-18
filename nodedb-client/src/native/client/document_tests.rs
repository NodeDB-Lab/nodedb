// SPDX-License-Identifier: Apache-2.0

use super::*;
use nodedb_types::protocol::ResponseStatus;
use nodedb_types::value::Value;

/// The put body is a native object holding every field typed: a Decimal
/// with its scale, a UUID, an instant and bytes.
#[test]
fn the_put_body_is_a_native_object_of_typed_fields() {
    let mut doc = Document::new("d1");
    doc.set("price", Value::Decimal("12.50".parse().unwrap()));
    doc.set(
        "uid",
        Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into()),
    );
    doc.set(
        "at",
        Value::DateTime(nodedb_types::NdbDateTime::from_micros(
            1_700_000_000_000_000,
        )),
    );
    doc.set("blob", Value::Bytes(vec![0, 255]));
    let body = native_document_body(&doc).expect("body encodes");
    assert_eq!(
        body[..2],
        [0x92, 0x07],
        "a native object opens with its tag"
    );
    assert_eq!(
        nodedb_types::object_msgpack::decode_object(&body).expect("body decodes"),
        Value::Object(doc.fields)
    );
}

fn hit(columns: &[&str], cells: Vec<Value>) -> NativeResponse {
    let mut resp = NativeResponse::ok(1);
    resp.columns = Some(columns.iter().map(|c| (*c).to_string()).collect());
    resp.rows = Some(vec![cells]);
    resp
}

#[test]
fn hit_rebuilds_every_field_with_its_wire_type() {
    let resp = hit(
        &["name", "age", "active"],
        vec![
            Value::String("alice".into()),
            Value::Integer(30),
            Value::Bool(true),
        ],
    );

    let doc = point_get_response_to_document("users", "u-1", resp)
        .expect("a well-formed hit must parse")
        .expect("a hit must yield a document");

    assert_eq!(doc.id, "u-1");
    assert_eq!(doc.get("name"), Some(&Value::String("alice".into())));
    assert_eq!(doc.get("age"), Some(&Value::Integer(30)));
    assert_eq!(doc.get("active"), Some(&Value::Bool(true)));
}

#[test]
fn the_stored_identity_cell_is_the_document_id_not_a_field() {
    let resp = hit(
        &["id", "name"],
        vec![Value::String("u-1".into()), Value::String("alice".into())],
    );
    let doc = point_get_response_to_document("users", "u-1", resp)
        .expect("a well-formed hit must parse")
        .expect("a hit must yield a document");
    assert_eq!(doc.id, "u-1");
    assert_eq!(doc.fields.len(), 1);
    assert_eq!(doc.get("name"), Some(&Value::String("alice".into())));
}

#[test]
fn hit_preserves_nested_structure() {
    let mut inner = std::collections::HashMap::new();
    inner.insert("city".to_string(), Value::String("KL".into()));
    let resp = hit(&["address"], vec![Value::Object(inner)]);

    let doc = point_get_response_to_document("users", "u-1", resp)
        .expect("a well-formed hit must parse")
        .expect("a hit must yield a document");

    match doc.get("address") {
        Some(Value::Object(obj)) => {
            assert_eq!(obj.get("city"), Some(&Value::String("KL".into())));
        }
        other => panic!("nested object must survive the wire, got {other:?}"),
    }
}

#[test]
fn miss_yields_none_not_an_error() {
    // The absent-row frame: OK status, no rows, no columns.
    let resp = NativeResponse::ok(1);
    assert_eq!(
        point_get_response_to_document("users", "missing", resp).expect("a miss is not a fault"),
        None
    );
}

#[test]
fn empty_row_list_yields_none() {
    let mut resp = NativeResponse::ok(1);
    resp.columns = Some(Vec::new());
    resp.rows = Some(Vec::new());
    assert_eq!(
        point_get_response_to_document("users", "missing", resp).expect("a miss is not a fault"),
        None
    );
}

#[test]
fn error_frame_is_an_error_not_a_miss() {
    let resp = NativeResponse::error(1, "42P01", "collection 'users' not found");
    assert_eq!(resp.status, ResponseStatus::Error);
    let err = point_get_response_to_document("users", "u-1", resp)
        .expect_err("a server error must never be reported as an absent document");
    assert!(err.to_string().contains("not found"));
}

#[test]
fn cell_count_mismatch_errors_instead_of_inventing_a_document() {
    // One named column, two cells: the frame cannot be mapped to fields.
    let resp = hit(&["name"], vec![Value::Integer(0), Value::Integer(1)]);
    let err = point_get_response_to_document("users", "u-1", resp)
        .expect_err("a shape the client cannot map must be an error");
    let msg = err.to_string();
    assert!(
        msg.contains("users"),
        "error must name the collection: {msg}"
    );
    assert!(msg.contains("u-1"), "error must name the id: {msg}");
    assert!(msg.contains("cells"), "error must say what arrived: {msg}");
}

#[test]
fn multi_row_frame_errors_instead_of_taking_the_first() {
    let mut resp = hit(&["name"], vec![Value::String("alice".into())]);
    resp.rows = Some(vec![
        vec![Value::String("alice".into())],
        vec![Value::String("bob".into())],
    ]);
    let err = point_get_response_to_document("users", "u-1", resp)
        .expect_err("a point get must never silently pick one of several rows");
    assert!(err.to_string().contains("one row"));
}

#[test]
fn document_with_no_fields_is_a_hit_not_a_miss() {
    // A stored document that has no fields arrives as one row with zero
    // cells — still a row, so it must not collapse into `Ok(None)`.
    let resp = hit(&[], Vec::new());
    let doc = point_get_response_to_document("users", "u-1", resp)
        .expect("an empty document is a well-formed hit")
        .expect("a row present means the document exists");
    assert_eq!(doc.id, "u-1");
    assert!(doc.fields.is_empty());
}

#[test]
fn versioned_get_decodes_document_and_version() {
    let mut resp = hit(&["name"], vec![Value::String("alice".into())]);
    resp.version = Some(77);
    let (doc, ver) = point_get_response_to_versioned_document("users", "u-1", resp)
        .expect("well-formed hit")
        .expect("present");
    assert_eq!(ver, 77);
    assert_eq!(doc.get("name"), Some(&Value::String("alice".into())));

    let miss = NativeResponse::ok(2);
    assert_eq!(
        point_get_response_to_versioned_document("users", "missing", miss).expect("miss"),
        None
    );

    let missing_ver = hit(&["name"], vec![Value::String("alice".into())]);
    assert!(
        point_get_response_to_versioned_document("users", "u-1", missing_ver).is_err(),
        "hit without version must error rather than fabricating 0"
    );
}

#[test]
fn put_if_version_decodes_affected_count_and_errors() {
    let mut matched = NativeResponse::ok(1);
    matched.rows_affected = Some(1);
    assert!(point_put_if_version_response_to_bool("users", "u-1", &matched).unwrap());

    let mut missed = NativeResponse::ok(2);
    missed.rows_affected = Some(0);
    assert!(!point_put_if_version_response_to_bool("users", "u-1", &missed).unwrap());

    let err_resp = NativeResponse::error(3, "42P01", "not found");
    assert!(point_put_if_version_response_to_bool("users", "u-1", &err_resp).is_err());

    let missing_count = NativeResponse::ok(4);
    assert!(point_put_if_version_response_to_bool("users", "u-1", &missing_count).is_err());
}
