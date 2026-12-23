// SPDX-License-Identifier: BUSL-1.1

//! Tests of the database catalog entry appliers.

use std::sync::Arc;

use nodedb_types::{DatabaseId, Hlc, MirrorStatus};

use super::database::clone_apply;
use crate::control::catalog_entry::apply::{ApplyOutcome, ApplyRefusal, apply_to};
use crate::control::catalog_entry::entry::CatalogEntry;
use crate::control::security::catalog::database_types::{
    DatabaseDescriptor, DatabaseStatus, ParentCloneRef,
};
use crate::control::security::catalog::{StoredCollection, SystemCatalog};
use crate::control::security::credential::store::CredentialStore;

/// The incarnation the proposer stamps on the test clone.
const SHADOW: Hlc = Hlc::new(1_000_000, 0);

fn open_catalog() -> (Arc<CredentialStore>, tempfile::TempDir) {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let store = Arc::new(
        CredentialStore::open(&tmp.path().join("system.redb")).expect("open credential store"),
    );
    (store, tmp)
}

fn clone_descriptor(source: DatabaseId, child: DatabaseId) -> DatabaseDescriptor {
    DatabaseDescriptor {
        id: child,
        name: "clone_target".into(),
        status: DatabaseStatus::Cloning,
        created_at_lsn: 20,
        quota_ref: 0,
        parent_clone: Some(ParentCloneRef {
            source_db_id: source,
            as_of_lsn: 10,
            as_of_ms: 0,
            kv_surrogate_ceiling: None,
        }),
        mirror_origin: None,
        audit_dml: nodedb_types::AuditDmlMode::None,
        idle_session_timeout_secs: 0,
    }
}

/// A shadow-stamp failure aborts the whole clone. Finishing the remaining
/// collections leaves this node answering queries its peers cannot.
#[test]
fn clone_apply_raises_instead_of_stamping_the_rest() {
    let (credentials, _tmp) = open_catalog();
    let catalog = credentials.catalog();
    let source = DatabaseId::new(1);
    let child = DatabaseId::new(2);
    for name in ["orders", "invoices"] {
        let mut coll = StoredCollection::stamped_for_test(5, name, "cloner");
        coll.database_id = source;
        apply_to(&CatalogEntry::PutCollection(Box::new(coll)), catalog)
            .expect("seed source collection");
    }

    catalog.fail_next_collection_write_for_test();
    let error = clone_apply(
        &clone_descriptor(source, child),
        source.as_u64(),
        SHADOW,
        catalog,
    )
    .expect_err("a failed shadow stamp must raise");
    assert!(error.to_string().contains("clone_database"), "{error}");

    let stamped = catalog.load_all_collections(child).expect("load target");
    assert!(
        stamped.is_empty(),
        "a raised clone leaves no partially stamped target: {stamped:?}"
    );
    // No lineage edge, so a replay re-runs the clone instead of skipping it.
    assert!(
        catalog
            .get_clone_children(source)
            .expect("read lineage")
            .is_empty()
    );
}

/// A completed clone leaves the lineage edge that marks it applied.
#[test]
fn clone_apply_writes_the_lineage_edge() {
    let (credentials, _tmp) = open_catalog();
    let catalog = credentials.catalog();
    let source = DatabaseId::new(1);
    let child = DatabaseId::new(2);
    let outcome = clone_apply(
        &clone_descriptor(source, child),
        source.as_u64(),
        SHADOW,
        catalog,
    )
    .expect("clone applies");
    assert_eq!(outcome, ApplyOutcome::Applied);
    assert_eq!(
        catalog.get_clone_children(source).expect("read lineage"),
        vec![child]
    );
}

/// A shadow is a new collection: it takes the clone's own incarnation and
/// its first descriptor version, never the source's.
#[test]
fn a_shadow_takes_a_fresh_incarnation() {
    let (credentials, _tmp) = open_catalog();
    let catalog = credentials.catalog();
    let source = DatabaseId::new(1);
    let child = DatabaseId::new(2);
    let mut coll = StoredCollection::stamped_for_test(5, "orders", "cloner");
    coll.database_id = source;
    catalog.put_collection(source, &coll).expect("seed source");
    let source_row = catalog
        .get_committed_collection(source, 5, "orders")
        .expect("read source")
        .expect("source row");

    let outcome = clone_apply(
        &clone_descriptor(source, child),
        source.as_u64(),
        SHADOW,
        catalog,
    )
    .expect("clone applies");
    assert_eq!(outcome, ApplyOutcome::Applied);

    let shadow = catalog
        .get_committed_collection(child, 5, "orders")
        .expect("read shadow")
        .expect("shadow row");
    assert_eq!(shadow.incarnation, SHADOW);
    assert_ne!(shadow.incarnation, source_row.incarnation);
    assert_eq!(shadow.descriptor_version, 1);
}

/// An unstamped clone entry is refused before it writes anything.
#[test]
fn an_unstamped_clone_is_refused() {
    let (credentials, _tmp) = open_catalog();
    let catalog = credentials.catalog();
    let source = DatabaseId::new(1);
    let child = DatabaseId::new(2);
    assert!(
        clone_apply(
            &clone_descriptor(source, child),
            source.as_u64(),
            Hlc::ZERO,
            catalog,
        )
        .is_err()
    );
    assert!(catalog.get_database(child).expect("read").is_none());
}

fn seed_cut_state(catalog: &SystemCatalog, db: DatabaseId) {
    let state = nodedb_types::MirrorCutState {
        ready_cut: 5,
        applied_cut: 5,
        applied_cut_hlc_ns: 7,
        cap_ordinal: 7,
        positions: Vec::new(),
        epochs: Vec::new(),
        fence_epoch: 0,
        source_timeline: None,
    };
    catalog
        .raise_mirror_cut_state(db, &state)
        .expect("seed cut state");
}

fn mirror_descriptor(db: DatabaseId, status: MirrorStatus) -> DatabaseDescriptor {
    DatabaseDescriptor {
        id: db,
        name: "mirror_db".to_string(),
        status: DatabaseStatus::Mirroring,
        created_at_lsn: 0,
        quota_ref: 0,
        parent_clone: None,
        mirror_origin: Some(nodedb_types::MirrorOrigin {
            source_cluster: "source".to_string(),
            source_database: db,
            source_database_name: "orders".to_string(),
            mode: nodedb_types::MirrorMode::Async,
            status,
        }),
        audit_dml: nodedb_types::AuditDmlMode::None,
        idle_session_timeout_secs: 0,
    }
}

/// `DeleteDatabase` removes the cut state on every node that applies it,
/// and a replay of it is a no-op.
#[test]
fn delete_removes_the_cut_state_and_replays_cleanly() {
    let (credentials, _tmp) = open_catalog();
    let catalog = credentials.catalog();
    let db = DatabaseId::new(1030);
    seed_cut_state(catalog, db);
    let entry = CatalogEntry::DeleteDatabase { db_id: db.as_u64() };
    for _ in 0..2 {
        apply_to(&entry, catalog).expect("delete database applies");
        assert!(catalog.get_mirror_cut_state(db).expect("read").is_none());
    }
}

/// A promoted mirror keeps its cut state: a replica behind the promotion
/// decides its held entries from the row.
#[test]
fn a_promotion_keeps_the_cut_state() {
    let (credentials, _tmp) = open_catalog();
    let catalog = credentials.catalog();
    let db = DatabaseId::new(1031);
    seed_cut_state(catalog, db);
    let entry = CatalogEntry::PutDatabase(Box::new(mirror_descriptor(db, MirrorStatus::Promoted)));
    apply_to(&entry, catalog).expect("promotion applies");
    assert!(catalog.get_mirror_cut_state(db).expect("read").is_some());
}

#[test]
fn a_following_descriptor_keeps_the_cut_state() {
    let (credentials, _tmp) = open_catalog();
    let catalog = credentials.catalog();
    let db = DatabaseId::new(1032);
    seed_cut_state(catalog, db);
    let entry = CatalogEntry::PutDatabase(Box::new(mirror_descriptor(db, MirrorStatus::Following)));
    apply_to(&entry, catalog).expect("descriptor applies");
    assert!(catalog.get_mirror_cut_state(db).expect("read").is_some());
}

fn plain_descriptor(id: u64, name: &str) -> DatabaseDescriptor {
    DatabaseDescriptor {
        id: DatabaseId::new(id),
        name: name.to_string(),
        status: DatabaseStatus::Active,
        created_at_lsn: 0,
        quota_ref: 0,
        parent_clone: None,
        mirror_origin: None,
        audit_dml: nodedb_types::AuditDmlMode::None,
        idle_session_timeout_secs: 0,
    }
}

fn put(descriptor: DatabaseDescriptor, catalog: &SystemCatalog) -> ApplyOutcome {
    apply_to(&CatalogEntry::PutDatabase(Box::new(descriptor)), catalog).expect("put applies")
}

fn assert_name_conflict(outcome: &ApplyOutcome) {
    assert!(
        matches!(
            outcome,
            ApplyOutcome::Refused(ApplyRefusal::CatalogConflict { .. })
        ),
        "{outcome:?}"
    );
}

/// A second database of a taken name is refused and writes nothing: the
/// name stays with the first database.
#[test]
fn a_taken_name_refuses_a_new_database() {
    let (credentials, _tmp) = open_catalog();
    let catalog = credentials.catalog();
    assert_eq!(
        put(plain_descriptor(10, "dup"), catalog),
        ApplyOutcome::Applied
    );

    assert_name_conflict(&put(plain_descriptor(11, "dup"), catalog));
    assert_eq!(
        catalog.get_database_id_by_name("dup").expect("lookup"),
        Some(DatabaseId::new(10))
    );
    assert!(
        catalog
            .get_database(DatabaseId::new(11))
            .expect("read")
            .is_none()
    );
}

/// A database keeps its own name on a re-put, and takes a free name on a
/// rename.
#[test]
fn a_database_renames_onto_a_free_name() {
    let (credentials, _tmp) = open_catalog();
    let catalog = credentials.catalog();
    assert_eq!(
        put(plain_descriptor(10, "a"), catalog),
        ApplyOutcome::Applied
    );
    assert_eq!(
        put(plain_descriptor(10, "a"), catalog),
        ApplyOutcome::Unchanged
    );

    assert_eq!(
        put(plain_descriptor(10, "b"), catalog),
        ApplyOutcome::Applied
    );
    assert_eq!(
        catalog.get_database_id_by_name("b").expect("lookup"),
        Some(DatabaseId::new(10))
    );
    assert_eq!(catalog.get_database_id_by_name("a").expect("lookup"), None);
}

/// A rename onto a name another database holds is refused: both databases
/// keep their names.
#[test]
fn a_rename_onto_a_taken_name_is_refused() {
    let (credentials, _tmp) = open_catalog();
    let catalog = credentials.catalog();
    put(plain_descriptor(10, "a"), catalog);
    put(plain_descriptor(11, "b"), catalog);

    assert_name_conflict(&put(plain_descriptor(11, "a"), catalog));
    assert_eq!(
        catalog.get_database_id_by_name("a").expect("lookup"),
        Some(DatabaseId::new(10))
    );
    assert_eq!(
        catalog.get_database_id_by_name("b").expect("lookup"),
        Some(DatabaseId::new(11))
    );
    let kept = catalog
        .get_database(DatabaseId::new(11))
        .expect("read")
        .expect("database 11");
    assert_eq!(kept.name, "b");
}

/// A clone onto a taken name is refused before it writes: no descriptor, no
/// shadow collection, and no lineage edge.
#[test]
fn a_refused_clone_writes_no_lineage_edge() {
    let (credentials, _tmp) = open_catalog();
    let catalog = credentials.catalog();
    let source = DatabaseId::new(1);
    let child = DatabaseId::new(2);
    let mut coll = StoredCollection::stamped_for_test(5, "orders", "cloner");
    coll.database_id = source;
    catalog.put_collection(source, &coll).expect("seed source");
    catalog
        .put_owner(&crate::control::security::catalog::StoredOwner {
            database_id: source.as_u64(),
            object_type: "collection".into(),
            object_name: "orders".into(),
            tenant_id: 5,
            owner_username: "cloner".into(),
        })
        .expect("seed owner");
    let target = clone_descriptor(source, child);
    put(plain_descriptor(10, &target.name), catalog);

    let entry = CatalogEntry::CloneDatabase {
        target_descriptor: Box::new(target),
        source_db_id: source.as_u64(),
        incarnation: SHADOW,
    };
    assert_name_conflict(&apply_to(&entry, catalog).expect("clone entry applies"));
    assert!(catalog.get_database(child).expect("read").is_none());
    assert!(
        catalog
            .load_all_collections(child)
            .expect("load target")
            .is_empty()
    );
    assert!(
        catalog
            .get_clone_children(source)
            .expect("read lineage")
            .is_empty()
    );
}

fn put_entry(id: u64, name: &str) -> CatalogEntry {
    CatalogEntry::PutDatabase(Box::new(plain_descriptor(id, name)))
}

/// A COMMIT refuses a batch in which two databases claim one name, and a name
/// held by a committed database.
#[test]
fn a_batch_claiming_one_name_twice_is_refused() {
    use crate::control::catalog_entry::database_names::check_batch;

    let (credentials, _tmp) = open_catalog();
    let catalog = credentials.catalog();
    assert_eq!(
        put(plain_descriptor(10, "held"), catalog),
        ApplyOutcome::Applied
    );

    let twice = [put_entry(20, "fresh"), put_entry(21, "fresh")];
    assert!(check_batch(twice.iter(), catalog).is_err());

    let against_committed = [put_entry(22, "held")];
    assert!(check_batch(against_committed.iter(), catalog).is_err());

    let distinct = [put_entry(20, "fresh"), put_entry(21, "other")];
    assert!(check_batch(distinct.iter(), catalog).is_ok());
}

/// A rename earlier in the batch frees its old name for a later entry.
#[test]
fn a_batch_rename_frees_the_old_name_for_a_later_entry() {
    use crate::control::catalog_entry::database_names::check_batch;

    let (credentials, _tmp) = open_catalog();
    let catalog = credentials.catalog();
    assert_eq!(
        put(plain_descriptor(10, "old"), catalog),
        ApplyOutcome::Applied
    );

    let batch = [put_entry(10, "new"), put_entry(11, "old")];
    assert!(check_batch(batch.iter(), catalog).is_ok());
}

/// A name an earlier entry of the batch gave a database is free again once a
/// later entry renames that database.
#[test]
fn a_batch_rename_frees_a_name_that_an_earlier_entry_gave() {
    use crate::control::catalog_entry::database_names::check_batch;

    let (credentials, _tmp) = open_catalog();
    let catalog = credentials.catalog();

    // Created as `a`, renamed to `b`, and `a` is taken again.
    let created_then_renamed = [put_entry(20, "a"), put_entry(20, "b"), put_entry(21, "a")];
    assert!(check_batch(created_then_renamed.iter(), catalog).is_ok());

    // A committed database renamed twice frees `b` for a later create.
    assert_eq!(
        put(plain_descriptor(10, "a"), catalog),
        ApplyOutcome::Applied
    );
    let renamed_twice = [put_entry(10, "b"), put_entry(10, "c"), put_entry(22, "b")];
    assert!(check_batch(renamed_twice.iter(), catalog).is_ok());

    // A name another database took after the rename stays taken.
    let reused_then_claimed = [
        put_entry(10, "b"),
        put_entry(23, "a"),
        put_entry(10, "c"),
        put_entry(24, "a"),
    ];
    assert!(check_batch(reused_then_claimed.iter(), catalog).is_err());
}

/// A drop earlier in the batch frees its name for a later create.
#[test]
fn a_batch_drop_frees_the_name_for_a_later_create() {
    use crate::control::catalog_entry::database_names::check_batch;

    let (credentials, _tmp) = open_catalog();
    let catalog = credentials.catalog();
    assert_eq!(
        put(plain_descriptor(10, "doomed"), catalog),
        ApplyOutcome::Applied
    );

    let recreate = [
        CatalogEntry::DeleteDatabase { db_id: 10 },
        put_entry(11, "doomed"),
    ];
    assert!(check_batch(recreate.iter(), catalog).is_ok());

    let created_then_dropped = [
        put_entry(20, "scratch"),
        CatalogEntry::DeleteDatabase { db_id: 20 },
        put_entry(21, "scratch"),
    ];
    assert!(check_batch(created_then_dropped.iter(), catalog).is_ok());

    let create_before_drop = [
        put_entry(11, "doomed"),
        CatalogEntry::DeleteDatabase { db_id: 10 },
    ];
    assert!(check_batch(create_before_drop.iter(), catalog).is_err());
}
