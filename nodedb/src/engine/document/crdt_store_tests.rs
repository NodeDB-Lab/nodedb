use super::*;
use crate::engine::crdt::tenant_state::TenantCrdtEngine;
use crate::types::TenantId;
use nodedb_crdt::constraint::ConstraintSet;
use nodedb_crdt::validator::ProposedChange;

fn make_crdt_engine() -> TenantCrdtEngine {
    TenantCrdtEngine::new(TenantId::new(1), 1, ConstraintSet::new()).unwrap()
}

#[test]
fn empty_get_returns_none() {
    let mut crdt = make_crdt_engine();
    let doc_engine = CrdtDocumentEngine::new(&mut crdt);
    assert!(doc_engine.get("col", "missing").expect("read").is_none());
}

#[test]
fn exists_returns_false_for_missing() {
    let mut crdt = make_crdt_engine();
    let doc_engine = CrdtDocumentEngine::new(&mut crdt);
    assert!(!doc_engine.exists("col", "missing"));
}

#[test]
fn get_returns_actual_document_fields() {
    let mut crdt = make_crdt_engine();

    let change = ProposedChange {
        collection: "users".into(),
        row_id: "u1".into(),
        surrogate: nodedb_types::Surrogate::new(1),
        fields: vec![
            ("name".into(), LoroValue::String("Alice".into())),
            ("age".into(), LoroValue::I64(30)),
        ],
    };
    crdt.validate_and_apply(
        1,
        nodedb_crdt::CrdtAuthContext::default(),
        &change,
        b"delta".to_vec(),
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .unwrap();

    let doc_engine = CrdtDocumentEngine::new(&mut crdt);
    let doc = doc_engine
        .get("users", "u1")
        .expect("read")
        .expect("should exist");

    assert_eq!(doc["name"], "Alice");
    assert_eq!(doc["age"], 30);
}

#[test]
fn get_reflects_latest_state_after_update() {
    let mut crdt = make_crdt_engine();

    let change1 = ProposedChange {
        collection: "users".into(),
        row_id: "u1".into(),
        surrogate: nodedb_types::Surrogate::new(1),
        fields: vec![("name".into(), LoroValue::String("Alice".into()))],
    };
    crdt.validate_and_apply(
        1,
        nodedb_crdt::CrdtAuthContext::default(),
        &change1,
        b"d1".to_vec(),
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .unwrap();

    let change2 = ProposedChange {
        collection: "users".into(),
        row_id: "u1".into(),
        surrogate: nodedb_types::Surrogate::new(1),
        fields: vec![("name".into(), LoroValue::String("Bob".into()))],
    };
    crdt.validate_and_apply(
        1,
        nodedb_crdt::CrdtAuthContext::default(),
        &change2,
        b"d2".to_vec(),
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .unwrap();

    let doc_engine = CrdtDocumentEngine::new(&mut crdt);
    let doc = doc_engine
        .get("users", "u1")
        .expect("read")
        .expect("should exist");
    assert_eq!(doc["name"], "Bob");
}
