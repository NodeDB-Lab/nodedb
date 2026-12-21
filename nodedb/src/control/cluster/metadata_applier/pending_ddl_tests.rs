use std::sync::Arc;

use nodedb_types::DatabaseId;

use super::*;
use crate::control::security::catalog::StoredCollection;
use crate::control::security::credential::CredentialStore;

fn target() -> CreatedCollection {
    CreatedCollection {
        database_id: DatabaseId::DEFAULT.as_u64(),
        tenant_id: 1,
        name: "orders".to_string(),
        hlc: Hlc::new(10, 0),
    }
}

fn open() -> (Arc<CredentialStore>, tempfile::TempDir) {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let store = Arc::new(CredentialStore::open(&tmp.path().join("system.redb")).expect("open"));
    (store, tmp)
}

fn seed(store: &CredentialStore, hlc: Hlc) {
    let mut row = StoredCollection::stamped_for_test(1, "orders", "tester");
    row.modification_hlc = hlc;
    store
        .catalog()
        .put_collection(DatabaseId::DEFAULT, &row)
        .expect("seed collection");
}

/// A cancel replayed after the same name was created for real must leave
/// the later collection's engine registered.
#[test]
fn replayed_cancel_spares_a_later_same_name_collection() {
    let (store, _tmp) = open();
    seed(&store, Hlc::new(30, 0));
    assert!(!cancel_owns_engine(&target(), store.catalog()).expect("read"));
}

#[test]
fn cancel_tears_down_when_no_row_holds_the_name() {
    let (store, _tmp) = open();
    assert!(cancel_owns_engine(&target(), store.catalog()).expect("read"));
}

/// The cancel records the teardown durably before it spawns the dispatch,
/// so the boot drain finishes a teardown a crash interrupted.
#[test]
fn cancel_queues_a_durable_reclaim_for_each_teardown() {
    let (store, _tmp) = open();
    let queued = queue_teardowns(store.catalog(), vec![target()], 42, 7).expect("queue teardown");
    assert_eq!(queued.len(), 1);

    let rows = store
        .catalog()
        .load_pending_reclaim_queue()
        .expect("load queue");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].database_id, DatabaseId::DEFAULT.as_u64());
    assert_eq!(rows[0].tenant_id, 1);
    assert_eq!(rows[0].name, "orders");
    assert_eq!(rows[0].purge_lsn, 42);
    assert_eq!(rows[0].target_hlc, Some(Hlc::new(10, 0)));
    assert!(rows[0].cancelled_create);
}

/// A committed row at the create's own clock means the create was
/// finalized. Its engine is live.
#[test]
fn cancel_spares_a_finalized_create() {
    let (store, _tmp) = open();
    seed(&store, Hlc::new(10, 0));
    assert!(!cancel_owns_engine(&target(), store.catalog()).expect("read"));
}
