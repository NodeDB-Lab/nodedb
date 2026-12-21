use std::sync::Arc;

use nodedb_types::MirrorStatus;

use super::*;
use crate::control::catalog_entry::apply::apply_to;
use crate::control::catalog_entry::entry::CatalogEntry;
use crate::control::security::catalog::StoredCollection;
use crate::control::security::catalog::database_types::{DatabaseStatus, ParentCloneRef};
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
    clone_apply(
        &clone_descriptor(source, child),
        source.as_u64(),
        SHADOW,
        catalog,
    )
    .expect("clone applies");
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

    clone_apply(
        &clone_descriptor(source, child),
        source.as_u64(),
        SHADOW,
        catalog,
    )
    .expect("clone applies");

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
