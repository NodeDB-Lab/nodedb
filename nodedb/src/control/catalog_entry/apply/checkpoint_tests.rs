use super::*;
use crate::control::catalog_entry::entry::CatalogEntry;
use crate::control::catalog_entry::{apply, decode, encode};

const TENANT: u64 = 7;
const DATABASE: u64 = 3;
const COLLECTION: &str = "documents";
const DOC: &str = "doc-1";
const NAME: &str = "launch-ready";

fn open_catalog() -> (tempfile::TempDir, SystemCatalog) {
    let dir = tempfile::tempdir().unwrap();
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();
    (dir, catalog)
}

fn sample(name: &str, created_at: u64) -> CheckpointRecord {
    sample_in(DATABASE, name, created_at)
}

fn sample_in(database_id: u64, name: &str, created_at: u64) -> CheckpointRecord {
    CheckpointRecord {
        database_id,
        tenant_id: TENANT,
        collection: COLLECTION.to_string(),
        doc_id: DOC.to_string(),
        checkpoint_name: name.to_string(),
        version_vector_json: "{\"n1\":4}".to_string(),
        created_by: "admin".to_string(),
        created_at,
    }
}

fn doc_in(database_id: u64) -> CheckpointDoc<'static> {
    CheckpointDoc::new(database_id, TENANT, COLLECTION, DOC)
}

fn doc() -> CheckpointDoc<'static> {
    doc_in(DATABASE)
}

fn names(catalog: &SystemCatalog) -> Vec<String> {
    catalog
        .list_checkpoints(doc(), 0)
        .unwrap()
        .into_iter()
        .map(|r| r.checkpoint_name)
        .collect()
}

#[test]
fn put_checkpoint_roundtrips_through_codec() {
    let entry = CatalogEntry::PutCheckpoint(Box::new(sample(NAME, 1_000)));
    match decode(&encode(&entry).unwrap()).unwrap() {
        CatalogEntry::PutCheckpoint(record) => {
            assert_eq!(record.database_id, DATABASE);
            assert_eq!(record.tenant_id, TENANT);
            assert_eq!(record.collection, COLLECTION);
            assert_eq!(record.doc_id, DOC);
            assert_eq!(record.checkpoint_name, NAME);
            assert_eq!(record.version_vector_json, "{\"n1\":4}");
            assert_eq!(record.created_by, "admin");
            assert_eq!(record.created_at, 1_000);
        }
        other => panic!("unexpected variant: {}", other.kind()),
    }
}

#[test]
fn delete_checkpoint_roundtrips_through_codec() {
    let entry = CatalogEntry::DeleteCheckpoint {
        database_id: DATABASE,
        tenant_id: TENANT,
        collection: COLLECTION.to_string(),
        doc_id: DOC.to_string(),
        checkpoint_name: NAME.to_string(),
    };
    match decode(&encode(&entry).unwrap()).unwrap() {
        CatalogEntry::DeleteCheckpoint {
            database_id,
            tenant_id,
            collection,
            doc_id,
            checkpoint_name,
        } => {
            assert_eq!(database_id, DATABASE);
            assert_eq!(tenant_id, TENANT);
            assert_eq!(collection, COLLECTION);
            assert_eq!(doc_id, DOC);
            assert_eq!(checkpoint_name, NAME);
        }
        other => panic!("unexpected variant: {}", other.kind()),
    }
}

/// The entry carries the compaction target as well as the boundary. A
/// target lost in the codec leaves every follower unable to compact.
#[test]
fn compact_history_roundtrips_through_codec() {
    let entry = CatalogEntry::CompactHistory {
        tenant_id: TENANT,
        database_id: DATABASE,
        collection: COLLECTION.to_string(),
        doc_id: DOC.to_string(),
        before_timestamp: 500,
        target_version_json: "{\"n1\":4}".to_string(),
    };
    match decode(&encode(&entry).unwrap()).unwrap() {
        CatalogEntry::CompactHistory {
            tenant_id,
            database_id,
            collection,
            doc_id,
            before_timestamp,
            target_version_json,
        } => {
            assert_eq!(tenant_id, TENANT);
            assert_eq!(database_id, DATABASE);
            assert_eq!(collection, COLLECTION);
            assert_eq!(doc_id, DOC);
            assert_eq!(before_timestamp, 500);
            assert_eq!(target_version_json, "{\"n1\":4}");
        }
        other => panic!("unexpected variant: {}", other.kind()),
    }
}

#[test]
fn apply_writes_and_removes_the_checkpoint_row() {
    let (_dir, catalog) = open_catalog();
    apply::apply_to(
        &CatalogEntry::PutCheckpoint(Box::new(sample(NAME, 1_000))),
        &catalog,
    )
    .unwrap();
    assert_eq!(names(&catalog), vec![NAME.to_string()]);

    apply::apply_to(
        &CatalogEntry::DeleteCheckpoint {
            database_id: DATABASE,
            tenant_id: TENANT,
            collection: COLLECTION.to_string(),
            doc_id: DOC.to_string(),
            checkpoint_name: NAME.to_string(),
        },
        &catalog,
    )
    .unwrap();
    assert!(names(&catalog).is_empty());
}

#[test]
fn deleting_an_absent_checkpoint_is_a_noop() {
    let (_dir, catalog) = open_catalog();
    delete(doc(), "never-created", &catalog).expect("delete absent");
}

/// Two databases of one tenant name the same collection, document, and
/// checkpoint. Applying a delete in one leaves the other's row standing.
#[test]
fn a_delete_in_one_database_leaves_the_other_databases_row() {
    let (_dir, catalog) = open_catalog();
    put(&sample_in(DATABASE, NAME, 1_000), &catalog).unwrap();
    put(&sample_in(DATABASE + 1, NAME, 2_000), &catalog).unwrap();

    apply::apply_to(
        &CatalogEntry::DeleteCheckpoint {
            database_id: DATABASE,
            tenant_id: TENANT,
            collection: COLLECTION.to_string(),
            doc_id: DOC.to_string(),
            checkpoint_name: NAME.to_string(),
        },
        &catalog,
    )
    .unwrap();

    assert!(names(&catalog).is_empty());
    let kept = catalog
        .list_checkpoints(doc_in(DATABASE + 1), 0)
        .expect("list");
    assert_eq!(kept.len(), 1, "the key is scoped by database");
    assert_eq!(kept[0].created_at, 2_000);
}

#[test]
fn range_delete_boundary_is_exclusive() {
    let (_dir, catalog) = open_catalog();
    put(&sample("older", 99), &catalog).unwrap();
    put(&sample("boundary", 100), &catalog).unwrap();
    put(&sample("newer", 101), &catalog).unwrap();

    apply::apply_to(
        &CatalogEntry::CompactHistory {
            tenant_id: TENANT,
            database_id: DATABASE,
            collection: COLLECTION.to_string(),
            doc_id: DOC.to_string(),
            before_timestamp: 100,
            target_version_json: "{\"n1\":4}".to_string(),
        },
        &catalog,
    )
    .unwrap();

    let mut remaining = names(&catalog);
    remaining.sort();
    assert_eq!(
        remaining,
        vec!["boundary".to_string(), "newer".to_string()],
        "created_at == before_timestamp survives the range delete"
    );
}

/// Applying `CompactHistory` records the owed compaction before post-apply
/// runs, so a crash before the fan-out leaves it for the boot drain.
#[test]
fn apply_records_the_owed_compaction() {
    let (_dir, catalog) = open_catalog();
    apply::apply_to(
        &CatalogEntry::CompactHistory {
            tenant_id: TENANT,
            database_id: DATABASE,
            collection: COLLECTION.to_string(),
            doc_id: DOC.to_string(),
            before_timestamp: 100,
            target_version_json: "{\"n1\":4}".to_string(),
        },
        &catalog,
    )
    .unwrap();

    let owed = catalog.load_pending_history_compactions().unwrap();
    assert_eq!(owed.len(), 1);
    assert_eq!(owed[0].database_id, DATABASE);
    assert_eq!(owed[0].tenant_id, TENANT);
    assert_eq!(owed[0].collection, COLLECTION);
    assert_eq!(owed[0].target_version_json, "{\"n1\":4}");
}

#[test]
fn range_delete_leaves_other_documents_alone() {
    let (_dir, catalog) = open_catalog();
    put(&sample("mine", 10), &catalog).unwrap();
    let mut other = sample("theirs", 10);
    other.doc_id = "doc-2".to_string();
    put(&other, &catalog).unwrap();

    delete_before(doc(), 1_000, &catalog).expect("range delete");

    assert!(names(&catalog).is_empty());
    assert_eq!(
        catalog
            .list_checkpoints(CheckpointDoc::new(DATABASE, TENANT, COLLECTION, "doc-2"), 0)
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn count_before_matches_the_range_delete() {
    let (_dir, catalog) = open_catalog();
    put(&sample("a", 1), &catalog).unwrap();
    put(&sample("b", 2), &catalog).unwrap();
    put(&sample("c", 9), &catalog).unwrap();

    let counted = catalog.count_checkpoints_before(doc(), 9).expect("count");
    let deleted = catalog.delete_checkpoints_before(doc(), 9).expect("delete");
    assert_eq!(counted, 2);
    assert_eq!(deleted, counted);
}
