use super::*;

fn msgpack(value: serde_json::Value) -> Vec<u8> {
    nodedb_types::json_to_msgpack_or_empty(&value)
}

fn id_filter(id: &str) -> Vec<u8> {
    let filter = ScanFilter {
        field: "id".into(),
        op: crate::bridge::scan_filter::FilterOp::Eq,
        value: nodedb_types::Value::String(id.into()),
        clauses: Vec::new(),
        expr: None,
    };
    zerompk::to_msgpack_vec(&vec![filter]).unwrap()
}

/// A row stored without an `id` field matches `id = '<identity>'`: the
/// image carries the identity the storage key holds.
#[test]
fn row_image_carries_the_key_identity() {
    let key = StorageKey::for_surrogate(Surrogate::new(42));
    let body = msgpack(serde_json::json!({ "body": "rust" }));
    let image = text_row_image(&key, &body, SparseBodyFormatRef::Document, "id").unwrap();
    let identity = key.to_identity();
    let gate = TextRowGate::new(
        &id_filter(identity.as_str()),
        &[],
        nodedb_crs::CrsContext::builtin_only(),
    )
    .unwrap();
    assert!(gate.admits(&image).unwrap());
    let other = TextRowGate::new(
        &id_filter("nope"),
        &[],
        nodedb_crs::CrsContext::builtin_only(),
    )
    .unwrap();
    assert!(!other.admits(&image).unwrap());
}

/// RLS naming `id` reads the injected identity too.
#[test]
fn rls_on_id_reads_the_key_identity() {
    let key = StorageKey::for_surrogate(Surrogate::new(7));
    let body = msgpack(serde_json::json!({ "body": "rust" }));
    let image = text_row_image(&key, &body, SparseBodyFormatRef::Document, "id").unwrap();
    let identity = key.to_identity();
    let gate = TextRowGate::new(
        &[],
        &id_filter(identity.as_str()),
        nodedb_crs::CrsContext::builtin_only(),
    )
    .unwrap();
    assert!(!gate.is_open());
    assert!(gate.admits(&image).unwrap());
}

/// A row of a declared-key collection carries no synthesized `id`: a
/// predicate on `id` finds nothing, and one on the key finds the key.
#[test]
fn a_declared_key_row_image_has_no_id() {
    let key = StorageKey::for_surrogate(Surrogate::new(9));
    let body = msgpack(serde_json::json!({ "sku": "p1", "body": "rust" }));
    let image = text_row_image(&key, &body, SparseBodyFormatRef::Document, "sku").unwrap();
    let identity = key.to_identity();
    let on_id = TextRowGate::new(
        &id_filter(identity.as_str()),
        &[],
        nodedb_crs::CrsContext::builtin_only(),
    )
    .unwrap();
    assert!(!on_id.admits(&image).unwrap());
    let sku = ScanFilter {
        field: "sku".into(),
        op: crate::bridge::scan_filter::FilterOp::Eq,
        value: nodedb_types::Value::String("p1".into()),
        clauses: Vec::new(),
        expr: None,
    };
    let on_key = TextRowGate::new(
        &zerompk::to_msgpack_vec(&vec![sku]).unwrap(),
        &[],
        nodedb_crs::CrsContext::builtin_only(),
    )
    .unwrap();
    assert!(on_key.admits(&image).unwrap());
}
