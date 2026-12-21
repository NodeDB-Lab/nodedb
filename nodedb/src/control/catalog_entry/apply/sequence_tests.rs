use std::sync::Arc;

use super::*;
use crate::control::catalog_entry::apply::apply_to;
use crate::control::catalog_entry::codec::{decode, encode};
use crate::control::catalog_entry::entry::CatalogEntry;
use crate::control::security::credential::store::CredentialStore;

/// Shared helper: open a fresh temp-dir-backed credential store
/// and return it alongside the TempDir (kept alive for the test).
fn open_catalog() -> (Arc<CredentialStore>, tempfile::TempDir) {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let store = Arc::new(
        CredentialStore::open(&tmp.path().join("system.redb")).expect("open credential store"),
    );
    (store, tmp)
}

fn row(value: i64, node_id: u64) -> SequenceState {
    SequenceState {
        current_value: value,
        is_called: true,
        reservation: Some(
            crate::control::security::catalog::sequence_types::SequenceReservation {
                node_id,
                request_id: 1,
            },
        ),
        ..SequenceState::new(3, 1, "counter".into(), 1, 1)
    }
}

/// Of two entries that read one row, the first in the log wins. A replay of
/// the first finds the row past it, and every node stays on one counter.
#[test]
fn a_reservation_applies_only_over_the_row_it_read() {
    let (store, _tmp) = open_catalog();
    let catalog = store.catalog();
    let read = |value: i64| {
        catalog
            .get_sequence_state(3, 1, "counter")
            .expect("read")
            .is_some_and(|held| held.current_value == value)
    };
    let first = CatalogEntry::ReserveSequenceRange {
        expected: None,
        next: Box::new(row(64, 1)),
    };
    let lost = CatalogEntry::ReserveSequenceRange {
        expected: None,
        next: Box::new(row(64, 2)),
    };
    let second = CatalogEntry::ReserveSequenceRange {
        expected: Some(Box::new(row(64, 1))),
        next: Box::new(row(128, 3)),
    };
    apply_to(&first, catalog).expect("first");
    apply_to(&lost, catalog).expect("lost");
    assert_eq!(
        catalog.get_sequence_state(3, 1, "counter").expect("read"),
        Some(row(64, 1))
    );
    apply_to(&second, catalog).expect("second");
    apply_to(&first, catalog).expect("replay");
    assert!(read(128));
}

#[test]
fn roundtrip_put_sequence() {
    let seq = StoredSequence::new(3, 1, "counter".into(), "bob".into());
    let entry = CatalogEntry::PutSequence(Box::new(seq));
    let bytes = encode(&entry).unwrap();
    match decode(&bytes).unwrap() {
        CatalogEntry::PutSequence(s) => {
            assert_eq!(s.database_id, 3);
            assert_eq!(s.tenant_id, 1);
            assert_eq!(s.name, "counter");
            assert_eq!(s.owner, "bob");
        }
        other => panic!("expected PutSequence, got {other:?}"),
    }
}

#[test]
fn roundtrip_delete_sequence() {
    let entry = CatalogEntry::DeleteSequence {
        database_id: 3,
        tenant_id: 42,
        name: "gone".into(),
        target_descriptor_version: 4,
        target_hlc: nodedb_types::Hlc::new(7, 1),
    };
    let bytes = encode(&entry).unwrap();
    match decode(&bytes).unwrap() {
        CatalogEntry::DeleteSequence {
            database_id,
            tenant_id,
            name,
            target_descriptor_version,
            target_hlc,
        } => {
            assert_eq!(target_descriptor_version, 4);
            assert_eq!(target_hlc, nodedb_types::Hlc::new(7, 1));
            assert_eq!(database_id, 3);
            assert_eq!(tenant_id, 42);
            assert_eq!(name, "gone");
        }
        other => panic!("expected DeleteSequence, got {other:?}"),
    }
}

#[test]
fn apply_put_then_delete_sequence() {
    let (credentials, _tmp) = open_catalog();
    let catalog = credentials.catalog();

    let seq = StoredSequence::new(3, 1, "orders_id_seq".into(), "alice".into());
    apply_to(&CatalogEntry::PutSequence(Box::new(seq)), catalog).expect("apply put_sequence");

    let loaded = catalog
        .get_sequence(3, 1, "orders_id_seq")
        .unwrap()
        .expect("present");
    assert_eq!(loaded.name, "orders_id_seq");

    apply_to(
        &CatalogEntry::DeleteSequence {
            database_id: 3,
            tenant_id: 1,
            name: "orders_id_seq".into(),
            target_descriptor_version: 0,
            target_hlc: nodedb_types::Hlc::ZERO,
        },
        catalog,
    )
    .expect("apply delete_sequence");

    assert!(
        catalog
            .get_sequence(3, 1, "orders_id_seq")
            .unwrap()
            .is_none()
    );
}

/// Owner rows are keyed by database. Two sequences sharing a name
/// in different databases own separate rows, and dropping one must
/// leave the other intact.
#[test]
fn an_owner_row_of_one_database_survives_a_drop_in_another() {
    let (credentials, _tmp) = open_catalog();
    let catalog = credentials.catalog();

    for (database_id, owner) in [(1u64, "alice"), (2u64, "bob")] {
        let seq = StoredSequence::new(database_id, 7, "shared_seq".into(), owner.into());
        apply_to(&CatalogEntry::PutSequence(Box::new(seq)), catalog).expect("apply put_sequence");
    }

    let owner_in = |database_id: u64| -> Option<String> {
        catalog
            .load_all_owners()
            .expect("load owners")
            .into_iter()
            .find(|o| {
                o.object_type == object_type::SEQUENCE
                    && o.database_id == database_id
                    && o.tenant_id == 7
                    && o.object_name == "shared_seq"
            })
            .map(|o| o.owner_username)
    };

    assert_eq!(owner_in(1).as_deref(), Some("alice"));
    assert_eq!(owner_in(2).as_deref(), Some("bob"));

    apply_to(
        &CatalogEntry::DeleteSequence {
            database_id: 1,
            tenant_id: 7,
            name: "shared_seq".into(),
            target_descriptor_version: 0,
            target_hlc: nodedb_types::Hlc::ZERO,
        },
        catalog,
    )
    .expect("apply delete_sequence");

    assert_eq!(
        owner_in(1),
        None,
        "the dropped database's owner row must be gone"
    );
    assert_eq!(
        owner_in(2).as_deref(),
        Some("bob"),
        "another database's owner row must survive"
    );
}
