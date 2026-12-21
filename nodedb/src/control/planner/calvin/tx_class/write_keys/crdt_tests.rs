use nodedb_types::{DatabaseId, QualifiedCollection};

use super::*;
use crate::control::cluster::calvin::scheduler::driver::helpers::expand_write_key_sets;
use crate::control::cluster::calvin::scheduler::lock::{LockKey, LockMode};

fn locks(op: &CrdtOp) -> Vec<(LockKey, LockMode)> {
    let mut keys = WriteKeys::default();
    add_keys(&mut keys, op).expect("a write");
    expand_write_key_sets(&keys.into_key_sets())
        .into_iter()
        .collect()
}

/// A sync delta is never sequenced: a Calvin resolve refuses it. The
/// extraction refuses it by name, so no builder sequences one and a
/// contended delta waits at the write gate instead of routing.
#[test]
fn a_sync_delta_is_refused_as_unsequenced() {
    let delta = CrdtOp::Apply {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        document_id: "t1".into(),
        delta: Vec::new(),
        peer_id: 1,
        mutation_id: 1,
        surrogate: nodedb_types::Surrogate::new(7),
        provenance: None,
        constraint_version_required: 0,
        expected_frontier_digest: None,
        valid_time: Default::default(),
    };
    let mut keys = WriteKeys::default();
    assert!(matches!(
        add_keys(&mut keys, &delta),
        Err(crate::Error::BadRequest { .. })
    ));
    assert!(keys.into_key_sets().is_empty());
}

fn collection_key() -> LockKey {
    LockKey::Collection {
        collection: std::sync::Arc::from("docs"),
    }
}

/// A constraint install takes its collection `Intent` alone, so it runs
/// beside a row writer of the collection.
#[test]
fn a_constraint_install_takes_its_collection_intent() {
    let collection = QualifiedCollection::new(DatabaseId::DEFAULT, "docs");
    let set = CrdtOp::SetConstraints {
        collection: collection.clone(),
        constraint_version: 1,
        constraints: Vec::new(),
    };
    let drop = CrdtOp::DropConstraints {
        collection,
        constraint_version: 2,
    };
    for op in [set, drop] {
        assert_eq!(locks(&op), vec![(collection_key(), LockMode::Intent)]);
    }
}

#[test]
fn doc_delete_many_locks_every_target_row_and_collection_intent() {
    let collection = QualifiedCollection::new(DatabaseId::DEFAULT, "docs");
    let op = CrdtOp::DocDeleteMany {
        collection,
        targets: vec![
            nodedb_physical::physical_plan::CrdtDeleteTarget {
                document_id: "a".into(),
                surrogate: Some(nodedb_types::Surrogate::new(1)),
            },
            nodedb_physical::physical_plan::CrdtDeleteTarget {
                document_id: "b".into(),
                surrogate: None,
            },
        ],
        returning: None,
        rls_filters: Vec::new(),
    };
    let keys = locks(&op);
    assert!(keys.contains(&(collection_key(), LockMode::Intent)));
    assert!(keys.contains(&(
        LockKey::Kv {
            collection: std::sync::Arc::from("docs"),
            key: std::sync::Arc::from(super::super::set::row_id_key("a")),
        },
        LockMode::Exclusive
    )));
    assert!(keys.contains(&(
        LockKey::Kv {
            collection: std::sync::Arc::from("docs"),
            key: std::sync::Arc::from(super::super::set::row_id_key("b")),
        },
        LockMode::Exclusive
    )));
}
