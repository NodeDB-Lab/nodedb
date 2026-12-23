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

/// `DROP t PURGE; CREATE t` in one transaction. Committed state still holds the
/// dropped row, and apply finds none.
#[test]
fn a_create_after_a_batched_purge_is_a_new_collection() {
    for create_only in [false, true] {
        let (store, _tmp) = make_catalog();
        let catalog = store.catalog();
        let mut old = StoredCollection::stamped_for_test(1, "orders", "tester");
        old.descriptor_version = 3;
        old.modification_hlc = Hlc::new(u64::MAX / 2, 0);
        old.incarnation = Hlc::new(30, 0);
        catalog
            .put_collection(DatabaseId::DEFAULT, &old)
            .expect("seed collection");
        let fresh = Box::new(StoredCollection::new(1, "orders", "second owner"));
        let create = if create_only {
            CatalogEntry::PutCollectionIfAbsent(fresh.clone())
        } else {
            CatalogEntry::PutCollection(fresh.clone())
        };
        let stamped = stamp_batch(
            vec![
                purge("orders"),
                create,
                CatalogEntry::PutCollection(fresh.clone()),
                purge("orders"),
                CatalogEntry::PutCollection(fresh),
            ],
            &HlcClock::new(),
            catalog,
        )
        .expect("stamp batch");
        let row = |index: usize| match &stamped[index] {
            CatalogEntry::PutCollection(row) | CatalogEntry::PutCollectionIfAbsent(row) => row,
            _ => panic!("expected a collection put at {index}"),
        };
        assert_eq!(target(&stamped[0]).descriptor_version, 3);
        assert_eq!(row(1).descriptor_version, 1);
        assert_eq!(row(1).owner, "second owner");
        assert_eq!(row(1).incarnation, row(1).modification_hlc);
        assert!(row(1).modification_hlc > old.modification_hlc);
        assert_eq!(row(2).descriptor_version, 2);
        assert_eq!(row(2).incarnation, row(1).incarnation);
        assert_eq!(target(&stamped[3]).hlc, row(2).modification_hlc);
        assert_eq!(row(4).descriptor_version, 1);
        assert!(row(4).incarnation > row(1).incarnation);
    }
}

/// A create-only topic put after a delete in the same batch takes a clock above
/// the deleted row, so a replayed delete does not remove the new topic.
#[test]
fn a_topic_recreated_in_a_batch_orders_after_the_deleted_one() {
    let (store, _tmp) = make_catalog();
    let catalog = store.catalog();
    let clock = HlcClock::new();
    let topic = || {
        CatalogEntry::CreateTopicIfAbsent(Box::new(crate::event::topic::TopicDef {
            database_id: DatabaseId::DEFAULT,
            tenant_id: 1,
            name: "tp".into(),
            retention: crate::event::cdc::stream_def::RetentionConfig {
                max_events: 1,
                max_age_secs: 1,
            },
            owner: "tester".into(),
            created_at: 0,
            last_sequence: 0,
            last_lsn: 0,
            last_epoch: 0,
            modification_hlc: Hlc::ZERO,
        }))
    };
    let committed = stamp(topic(), &clock, catalog).expect("stamp");
    crate::control::catalog_entry::apply::apply_to(&committed, catalog).expect("apply");
    let stamped = stamp_batch(
        vec![
            CatalogEntry::DeleteTopicWithConsumerGroups {
                database_id: DatabaseId::DEFAULT.as_u64(),
                tenant_id: 1,
                name: "tp".into(),
                target_hlc: Hlc::ZERO,
            },
            topic(),
        ],
        &clock,
        catalog,
    )
    .expect("stamp batch");
    let (_, recreated) = written_row(&stamped[1]).expect("topic row");
    assert!(recreated.hlc > target(&stamped[0]).hlc);
}
