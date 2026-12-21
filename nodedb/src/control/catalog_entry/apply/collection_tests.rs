use std::sync::Arc;

use nodedb_types::{DatabaseId, HlcClock};

use super::*;
use crate::control::catalog_entry::apply::apply_to;
use crate::control::catalog_entry::codec::{decode, encode};
use crate::control::catalog_entry::descriptor_stamp::stamp;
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

#[test]
fn roundtrip_put_collection() {
    let stored = StoredCollection::new(7, "orders", "alice");
    let entry = CatalogEntry::PutCollection(Box::new(stored));
    let bytes = encode(&entry).expect("encode");
    let decoded = decode(&bytes).expect("decode");
    match decoded {
        CatalogEntry::PutCollection(s) => {
            assert_eq!(s.tenant_id, 7);
            assert_eq!(s.name, "orders");
            assert_eq!(s.owner, "alice");
        }
        other => panic!("expected PutCollection, got {other:?}"),
    }
}

#[test]
fn roundtrip_deactivate_collection() {
    let entry = CatalogEntry::DeactivateCollection {
        database_id: 0,
        tenant_id: 3,
        name: "legacy".into(),
        descriptor_version: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    };
    let bytes = encode(&entry).unwrap();
    match decode(&bytes).unwrap() {
        CatalogEntry::DeactivateCollection {
            database_id,
            tenant_id,
            name,
            ..
        } => {
            assert_eq!(database_id, 0);
            assert_eq!(tenant_id, 3);
            assert_eq!(name, "legacy");
        }
        other => panic!("expected DeactivateCollection, got {other:?}"),
    }
}

#[test]
fn apply_put_collection_writes_redb() {
    let (credentials, _tmp) = open_catalog();
    let catalog = credentials.catalog();

    let stored = StoredCollection::stamped_for_test(1, "widgets", "carol");
    apply_to(&CatalogEntry::PutCollection(Box::new(stored)), catalog)
        .expect("apply put_collection");

    let loaded = catalog
        .get_collection(DatabaseId::DEFAULT, 1, "widgets")
        .unwrap()
        .expect("present");
    assert_eq!(loaded.name, "widgets");
    assert_eq!(loaded.owner, "carol");
    assert!(loaded.is_active);
}

#[test]
fn apply_deactivate_collection_preserves_record() {
    let (credentials, _tmp) = open_catalog();
    let catalog = credentials.catalog();

    // Set up through `apply_to` so the owner row is written alongside the
    // primary row, avoiding an orphan-row integrity trip on deactivate.
    let stored = StoredCollection::stamped_for_test(1, "archived", "carol");
    apply_to(&CatalogEntry::PutCollection(Box::new(stored)), catalog)
        .expect("apply put_collection");

    apply_to(
        &CatalogEntry::DeactivateCollection {
            database_id: 0,
            tenant_id: 1,
            name: "archived".into(),
            descriptor_version: 0,
            modification_hlc: nodedb_types::Hlc::ZERO,
        },
        catalog,
    )
    .expect("apply deactivate_collection");

    let loaded = catalog
        .get_collection(DatabaseId::DEFAULT, 1, "archived")
        .unwrap()
        .expect("record preserved");
    assert!(!loaded.is_active);
}

/// DROP COLLECTION is a soft delete, so it must advance the same ordering
/// metadata a CREATE or ALTER does — a replayed CREATE cannot be ordered
/// against the current row otherwise, and retention (which reads
/// `modification_hlc` as the drop time) measures from the original
/// CREATE instead. Drives the entry through the exact production path:
/// `descriptor_stamp::stamp` then `apply_to`.
#[test]
fn apply_deactivate_collection_advances_descriptor_version_and_hlc() {
    let (credentials, _tmp) = open_catalog();
    let catalog = credentials.catalog();
    let clock = HlcClock::new();

    let stored = StoredCollection::new(1, "audit_log", "carol");
    let create = stamp(
        CatalogEntry::PutCollection(Box::new(stored)),
        &clock,
        catalog,
    )
    .expect("stamp");
    let CatalogEntry::PutCollection(created) = &create else {
        panic!("expected PutCollection");
    };
    let create_version = created.descriptor_version;
    let create_hlc = created.modification_hlc;
    apply_to(&create, catalog).expect("apply put_collection");

    let deactivate = stamp(
        CatalogEntry::DeactivateCollection {
            database_id: 0,
            tenant_id: 1,
            name: "audit_log".into(),
            descriptor_version: 0,
            modification_hlc: nodedb_types::Hlc::ZERO,
        },
        &clock,
        catalog,
    )
    .expect("stamp");
    apply_to(&deactivate, catalog).expect("apply deactivate_collection");

    let loaded = catalog
        .get_collection(DatabaseId::DEFAULT, 1, "audit_log")
        .unwrap()
        .expect("record preserved");
    assert!(!loaded.is_active);
    assert_eq!(
        loaded.descriptor_version,
        create_version + 1,
        "DROP must consume its own descriptor version, not leave the CREATE's version in place"
    );
    assert!(
        loaded.modification_hlc > create_hlc,
        "DROP must stamp a fresh modification_hlc, not leave the CREATE's HLC in place"
    );
}

/// `deactivate()` must stamp `deactivated_at_ns` from the same
/// `modification_hlc.wall_ns` it stamps on the row. `resolve_retention`
/// reads this field instead of `modification_hlc`, so a mismatch here
/// skews retention.
#[test]
fn apply_deactivate_collection_stamps_deactivated_at_ns_from_modification_hlc() {
    let (credentials, _tmp) = open_catalog();
    let catalog = credentials.catalog();
    let clock = HlcClock::new();

    let stored = StoredCollection::new(1, "deactivated_stamp", "carol");
    let create = stamp(
        CatalogEntry::PutCollection(Box::new(stored)),
        &clock,
        catalog,
    )
    .expect("stamp");
    apply_to(&create, catalog).expect("apply put_collection");

    let deactivate = stamp(
        CatalogEntry::DeactivateCollection {
            database_id: 0,
            tenant_id: 1,
            name: "deactivated_stamp".into(),
            descriptor_version: 0,
            modification_hlc: nodedb_types::Hlc::ZERO,
        },
        &clock,
        catalog,
    )
    .expect("stamp");
    apply_to(&deactivate, catalog).expect("apply deactivate_collection");

    let loaded = catalog
        .get_collection(DatabaseId::DEFAULT, 1, "deactivated_stamp")
        .unwrap()
        .expect("record preserved");
    assert_ne!(
        loaded.deactivated_at_ns, 0,
        "deactivate() must stamp a non-zero deactivated_at_ns"
    );
    assert_eq!(
        loaded.deactivated_at_ns, loaded.modification_hlc.wall_ns,
        "deactivated_at_ns must equal the stamped modification_hlc.wall_ns"
    );
}

#[test]
fn purge_collection_is_scoped_to_database() {
    let (credentials, _tmp) = open_catalog();
    let catalog = credentials.catalog();
    let default = StoredCollection::stamped_for_test(1, "shared", "default_owner");
    let mut other = StoredCollection::stamped_for_test(1, "shared", "other_owner");
    other.database_id = DatabaseId::new(9);
    apply_to(&CatalogEntry::PutCollection(Box::new(default)), catalog)
        .expect("apply put_collection");
    apply_to(&CatalogEntry::PutCollection(Box::new(other)), catalog).expect("apply put_collection");

    // `PurgeCollection` only deactivates the row; `finalize_purge` deletes it.
    // Drive both to assert the delete is scoped to the target database.
    apply_to(
        &CatalogEntry::PurgeCollection {
            database_id: 9,
            tenant_id: 1,
            name: "shared".into(),
            target_descriptor_version: 0,
            target_hlc: nodedb_types::Hlc::ZERO,
        },
        catalog,
    )
    .expect("apply purge_collection");
    finalize_purge(9, 1, "shared", catalog).expect("finalize purge for database 9");

    assert!(
        catalog
            .get_collection(DatabaseId::new(9), 1, "shared")
            .unwrap()
            .is_none()
    );
    assert!(
        catalog
            .get_collection(DatabaseId::DEFAULT, 1, "shared")
            .unwrap()
            .is_some()
    );
    let owners = catalog.load_all_owners().unwrap();
    assert!(!owners.iter().any(|owner| owner.database_id == 9));
    assert!(owners.iter().any(|owner| owner.database_id == 0));
}

/// A rejected catalog write reaches the metadata applier, which halts the
/// watermark. Swallowing it acks an entry this node never applied.
#[test]
fn apply_put_collection_raises_when_the_catalog_write_fails() {
    let (credentials, _tmp) = open_catalog();
    let catalog = credentials.catalog();
    catalog.fail_next_collection_write_for_test();

    let stored = StoredCollection::stamped_for_test(1, "wedged", "carol");
    let error = apply_to(&CatalogEntry::PutCollection(Box::new(stored)), catalog)
        .expect_err("a failed catalog write must raise, not be swallowed");

    assert!(error.to_string().contains("wedged"), "{error}");
    assert!(
        catalog
            .get_collection(DatabaseId::DEFAULT, 1, "wedged")
            .unwrap()
            .is_none()
    );
}

#[test]
fn apply_deactivate_missing_is_noop() {
    let (credentials, _tmp) = open_catalog();
    let catalog = credentials.catalog();
    apply_to(
        &CatalogEntry::DeactivateCollection {
            database_id: 0,
            tenant_id: 1,
            name: "ghost".into(),
            descriptor_version: 0,
            modification_hlc: nodedb_types::Hlc::ZERO,
        },
        catalog,
    )
    .expect("apply deactivate_collection on missing row is a no-op, not an error");
    assert!(
        catalog
            .get_collection(DatabaseId::DEFAULT, 1, "ghost")
            .unwrap()
            .is_none()
    );
}

#[test]
fn prepare_purge_reports_the_row_it_deactivated() {
    let (credentials, _tmp) = open_catalog();
    let catalog = credentials.catalog();
    let stored = StoredCollection::stamped_for_test(1, "orders", "tester");
    apply_to(&CatalogEntry::PutCollection(Box::new(stored)), catalog).expect("apply");

    let found = prepare_purge(0, 1, "orders", catalog).expect("prepare purge");
    assert!(found);
    assert!(
        !catalog
            .get_collection(DatabaseId::DEFAULT, 1, "orders")
            .unwrap()
            .expect("row preserved")
            .is_active
    );
}

/// The replicated applier runs on nodes that can lack the row, so
/// `prepare_purge` reports the miss instead of raising.
#[test]
fn prepare_purge_reports_a_missing_row_without_raising() {
    let (credentials, _tmp) = open_catalog();
    let catalog = credentials.catalog();
    let found = prepare_purge(0, 1, "ghost", catalog).expect("missing row is not a read failure");
    assert!(!found);
}

fn vector_model(collection: &str, column: &str) -> nodedb_types::VectorModelEntry {
    nodedb_types::VectorModelEntry {
        database_id: 0,
        tenant_id: 1,
        collection: collection.to_string(),
        column: column.to_string(),
        metadata: nodedb_types::VectorModelMetadata {
            model: "all-MiniLM-L6-v2".to_string(),
            dimensions: 384,
            created_at: "2026-01-01".to_string(),
            strict_dimensions: true,
        },
    }
}

/// A model row survives its collection only to hand stale dimension
/// enforcement to the next collection of the same name.
#[test]
fn purging_a_collection_removes_its_vector_model_rows() {
    let (credentials, _tmp) = open_catalog();
    let catalog = credentials.catalog();
    catalog
        .put_vector_model(&vector_model("chunks", "embedding"))
        .expect("put model");
    catalog
        .put_vector_model(&vector_model("notes", "embedding"))
        .expect("put sibling model");

    purge_index_records(0, 1, "chunks", catalog).expect("purge");

    assert!(
        catalog
            .get_vector_model(0, 1, "chunks", "embedding")
            .unwrap()
            .is_none(),
        "the purged collection leaves no embedding-model row"
    );
    assert!(
        catalog
            .get_vector_model(0, 1, "notes", "embedding")
            .unwrap()
            .is_some(),
        "a sibling collection keeps its own row"
    );
}

/// `SET VECTOR METADATA` needs no index, so a purge driven by the index
/// list alone leaves this row behind.
#[test]
fn purging_a_collection_removes_a_model_row_no_index_covers() {
    let (credentials, _tmp) = open_catalog();
    let catalog = credentials.catalog();
    catalog
        .put_vector_model(&vector_model("chunks", "unindexed_column"))
        .expect("put model");

    purge_index_records(0, 1, "chunks", catalog).expect("purge");

    assert!(
        catalog
            .list_vector_models_for_collection(0, 1, "chunks")
            .unwrap()
            .is_empty()
    );
}

/// The key is database-scoped, so a same-named collection in another
/// database keeps its enforcement.
#[test]
fn purging_a_collection_spares_the_same_name_in_another_database() {
    let (credentials, _tmp) = open_catalog();
    let catalog = credentials.catalog();
    let mut other = vector_model("chunks", "embedding");
    other.database_id = 1024;
    catalog
        .put_vector_model(&vector_model("chunks", "embedding"))
        .expect("put model");
    catalog
        .put_vector_model(&other)
        .expect("put other database");

    purge_index_records(0, 1, "chunks", catalog).expect("purge");

    assert!(
        catalog
            .get_vector_model(1024, 1, "chunks", "embedding")
            .unwrap()
            .is_some()
    );
}

#[test]
fn adopt_deactivation_time_guards_against_undrop_recreate_and_replay() {
    let (credentials, _tmp) = open_catalog();
    let catalog = credentials.catalog();

    let mut dropped = StoredCollection::stamped_for_test(1, "legacy", "carol");
    dropped.is_active = false;
    dropped.deactivated_at_ns = 0;
    apply_to(
        &CatalogEntry::PutCollection(Box::new(dropped.clone())),
        catalog,
    )
    .expect("seed deactivated collection");

    let adopt = CatalogEntry::AdoptDeactivationTime {
        database_id: 0,
        tenant_id: 1,
        name: "legacy".into(),
        target_incarnation: dropped.incarnation,
        target_descriptor_version: dropped.descriptor_version,
        target_hlc: dropped.modification_hlc,
        deactivated_at_ns: 9_999,
    };
    let encoded = encode(&adopt).expect("encode");
    let decoded = decode(&encoded).expect("decode");

    // Concurrent UNDROP happens before adopt applies: adopt refuses and leaves collection active.
    let mut undropped = dropped.clone();
    undropped.is_active = true;
    undropped.descriptor_version += 1;
    undropped.modification_hlc = nodedb_types::Hlc::new(999, 0);
    apply_to(&CatalogEntry::PutCollection(Box::new(undropped)), catalog).expect("apply undrop");

    let refused = apply_to(&decoded, catalog).expect("refuse concurrent undrop");
    assert!(matches!(refused, ApplyOutcome::Refused(_)), "{refused:?}");
    let live = catalog
        .get_collection(DatabaseId::DEFAULT, 1, "legacy")
        .unwrap()
        .expect("undropped stays");
    assert!(live.is_active);
    assert_eq!(live.deactivated_at_ns, 0);

    // On a matching inactive row with deactivated_at_ns == 0, adopt applies once and replays unchanged.
    let mut dropped2 = StoredCollection::stamped_for_test(1, "adopt_ok", "carol");
    dropped2.is_active = false;
    dropped2.deactivated_at_ns = 0;
    apply_to(
        &CatalogEntry::PutCollection(Box::new(dropped2.clone())),
        catalog,
    )
    .expect("seed adopt_ok");
    let adopt_ok = CatalogEntry::AdoptDeactivationTime {
        database_id: 0,
        tenant_id: 1,
        name: "adopt_ok".into(),
        target_incarnation: dropped2.incarnation,
        target_descriptor_version: dropped2.descriptor_version,
        target_hlc: dropped2.modification_hlc,
        deactivated_at_ns: 7_777,
    };
    assert_eq!(
        apply_to(&adopt_ok, catalog).expect("apply"),
        ApplyOutcome::Applied
    );
    assert_eq!(
        catalog
            .get_collection(DatabaseId::DEFAULT, 1, "adopt_ok")
            .unwrap()
            .unwrap()
            .deactivated_at_ns,
        7_777
    );
    assert_eq!(
        apply_to(&adopt_ok, catalog).expect("idempotent replay"),
        ApplyOutcome::Unchanged
    );
}
