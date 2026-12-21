use std::sync::Arc;

use nodedb_types::DatabaseId;

use super::*;
use crate::control::catalog_entry::descriptor_stamp::{stamp, stamp_batch};
use crate::control::security::catalog::StoredCollection;
use crate::control::security::credential::CredentialStore;

fn make_catalog() -> (Arc<CredentialStore>, tempfile::TempDir) {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let store = Arc::new(CredentialStore::open(&tmp.path().join("system.redb")).expect("open"));
    (store, tmp)
}

fn purge(name: &str) -> CatalogEntry {
    CatalogEntry::PurgeCollection {
        database_id: DatabaseId::DEFAULT.as_u64(),
        tenant_id: 1,
        name: name.to_string(),
        target_descriptor_version: 0,
        target_hlc: Hlc::ZERO,
    }
}

fn target(entry: &CatalogEntry) -> Incarnation {
    super::super::target::carried_target(entry).expect("fenced delete")
}

#[test]
fn purge_targets_the_committed_row() {
    let (store, _tmp) = make_catalog();
    let catalog = store.catalog();
    let mut row = StoredCollection::stamped_for_test(1, "orders", "tester");
    row.descriptor_version = 3;
    row.modification_hlc = Hlc::new(30, 0);
    catalog
        .put_collection(DatabaseId::DEFAULT, &row)
        .expect("seed collection");

    let stamped = stamp(purge("orders"), &HlcClock::new(), catalog).expect("stamp");
    assert_eq!(
        target(&stamped),
        Incarnation {
            descriptor_version: 3,
            hlc: Hlc::new(30, 0),
        }
    );
}

/// An absent row leaves the target unstamped. Apply then acknowledges the
/// purge against any stamped row, which can only be a later incarnation.
#[test]
fn purge_of_an_absent_row_stays_unstamped() {
    let (store, _tmp) = make_catalog();
    let stamped = stamp(purge("orders"), &HlcClock::new(), store.catalog()).expect("stamp");
    assert_eq!(target(&stamped), Incarnation::UNSTAMPED);
}

/// `CREATE t; DROP t PURGE` in one transaction: committed state has no
/// row yet, so the purge targets the create stamped before it.
#[test]
fn batched_purge_targets_the_preceding_create() {
    let (store, _tmp) = make_catalog();
    let stamped = stamp_batch(
        vec![
            CatalogEntry::PutCollection(Box::new(StoredCollection::new(1, "orders", "tester"))),
            purge("orders"),
        ],
        &HlcClock::new(),
        store.catalog(),
    )
    .expect("stamp batch");
    let CatalogEntry::PutCollection(created) = &stamped[0] else {
        panic!("expected PutCollection");
    };
    assert_eq!(
        target(&stamped[1]),
        Incarnation {
            descriptor_version: created.descriptor_version,
            hlc: created.modification_hlc,
        }
    );
}

#[test]
fn unversioned_put_orders_after_the_row_it_replaces() {
    let clock = HlcClock::new();
    let ahead = Hlc::new(u64::MAX / 2, 0);
    assert!(after(Some(ahead), &clock, clock.now()) > ahead);
    let now = clock.now();
    assert_eq!(after(None, &clock, now), now);
}
