use nodedb_crdt::constraint::ConstraintSet;
use nodedb_crdt::validator::ProposedChange;

use crate::types::TenantId;

use super::*;

#[test]
fn separate_collections_have_isolated_docs() {
    let mut engine = TenantCrdtEngine::new(TenantId::new(1), 0, ConstraintSet::new()).unwrap();

    let change = ProposedChange {
        collection: "users".into(),
        row_id: "u1".into(),
        surrogate: nodedb_types::Surrogate::new(1),
        fields: vec![("name".into(), LoroValue::String("Alice".into()))],
    };
    engine
        .validate_and_apply(
            1,
            nodedb_crdt::CrdtAuthContext::default(),
            &change,
            b"d".to_vec(),
            &nodedb_crs::CrsContext::builtin_only(),
        )
        .unwrap();

    assert!(engine.row_exists("users", "u1"));
    assert!(!engine.row_exists("orders", "u1"));
    assert!(engine.read_row("users", "u1").is_some());
    assert!(engine.read_row("orders", "u1").is_none());
}

/// A purge drops the collection's Loro doc, so no snapshot export carries
/// the history of its rows. Other collections keep theirs.
#[test]
fn a_purge_drops_the_collection_doc_and_its_history() {
    let mut engine = TenantCrdtEngine::new(TenantId::new(1), 0, ConstraintSet::new()).unwrap();
    for (collection, surrogate) in [("users", 1), ("orders", 2)] {
        let change = ProposedChange {
            collection: collection.into(),
            row_id: "r1".into(),
            surrogate: nodedb_types::Surrogate::new(surrogate),
            fields: vec![("secret".into(), LoroValue::String("s3cr3t".into()))],
        };
        engine
            .validate_and_apply(
                1,
                nodedb_crdt::CrdtAuthContext::default(),
                &change,
                b"d".to_vec(),
                &nodedb_crs::CrsContext::builtin_only(),
            )
            .unwrap();
    }

    assert_eq!(engine.purge_collection("users").unwrap(), 1);

    let exported: Vec<String> = engine
        .export_all_snapshots()
        .unwrap()
        .into_iter()
        .map(|(collection, _)| collection)
        .collect();
    assert_eq!(exported, vec!["orders".to_string()]);
    assert!(engine.export_snapshot_bytes("users").unwrap().is_none());
    assert!(!engine.collection_names().contains(&"users".to_string()));
    assert_eq!(engine.purge_collection("users").unwrap(), 0, "idempotent");
}

fn write(engine: &mut TenantCrdtEngine, row_id: &str, surrogate: u32, value: &str) {
    let change = ProposedChange {
        collection: "notes".into(),
        row_id: row_id.into(),
        surrogate: nodedb_types::Surrogate::new(surrogate),
        fields: vec![("body".into(), LoroValue::String(value.into()))],
    };
    engine
        .validate_and_apply(
            1,
            nodedb_crdt::CrdtAuthContext::default(),
            &change,
            b"d".to_vec(),
            &nodedb_crs::CrsContext::builtin_only(),
        )
        .unwrap();
}

/// A drop and a same-name create start a new incarnation, and the new
/// document mints its operations under a new peer id. A peer that still
/// holds the dropped document's history takes the new document's
/// operations as new ones, never as operations it already holds.
#[test]
fn a_recreated_collection_never_reuses_an_operation_id() {
    let first = nodedb_types::Hlc::new(1_000, 0);
    let second = nodedb_types::Hlc::new(2_000, 0);
    let mut engine = TenantCrdtEngine::new(TenantId::new(1), 0, ConstraintSet::new()).unwrap();
    engine.bind_incarnation("notes", first).unwrap();
    write(&mut engine, "r1", 1, "dropped");
    let dropped_peer = engine.peer_id_of("notes");
    // A client that synced the collection before the drop.
    let dropped_history = engine.export_snapshot_bytes("notes").unwrap().unwrap();

    engine.purge_collection("notes").unwrap();
    engine.bind_incarnation("notes", second).unwrap();
    write(&mut engine, "r2", 2, "fresh");
    let fresh_peer = engine.peer_id_of("notes");
    assert_ne!(
        fresh_peer, dropped_peer,
        "the new incarnation mints new ids"
    );

    let client = nodedb_crdt::state::CrdtState::from_local_snapshot(99, &dropped_history).unwrap();
    let fresh = engine.export_snapshot_bytes("notes").unwrap().unwrap();
    client.import(&fresh).unwrap();
    assert!(
        client.read_row("notes", "r2").is_some(),
        "the new row reaches a peer holding the dropped history"
    );
}

/// A document loaded before its collection's incarnation is bound mints
/// its later operations under the derived peer id. A binding to a
/// different incarnation drops a document of the earlier one.
#[test]
fn binding_an_incarnation_rebinds_or_drops_the_document() {
    let first = nodedb_types::Hlc::new(1_000, 0);
    let second = nodedb_types::Hlc::new(2_000, 0);
    let mut engine = TenantCrdtEngine::new(TenantId::new(1), 0, ConstraintSet::new()).unwrap();
    write(&mut engine, "r1", 1, "loaded");
    engine.bind_incarnation("notes", first).unwrap();
    assert_eq!(
        engine.collection_peer_id_for_test("notes"),
        Some(TenantCrdtEngine::collection_peer_id(0, "notes", first)),
    );
    assert!(engine.row_exists("notes", "r1"), "the loaded rows stay");

    engine.bind_incarnation("notes", second).unwrap();
    assert!(
        !engine.row_exists("notes", "r1"),
        "a document of a dropped incarnation goes"
    );
}
