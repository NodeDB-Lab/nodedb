use super::*;

const TENANT: u64 = 7;
const COLLECTION: &str = "documents";
const DOC: &str = "doc-1";

fn make_catalog() -> (tempfile::TempDir, SystemCatalog) {
    let dir = tempfile::tempdir().unwrap();
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();
    (dir, catalog)
}

fn record(database_id: u64, name: &str, created_at: u64) -> CheckpointRecord {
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

fn doc(database_id: u64) -> CheckpointDoc<'static> {
    CheckpointDoc::new(database_id, TENANT, COLLECTION, DOC)
}

/// Two databases of one tenant hold a same-named checkpoint on a same-named
/// collection. Each keeps its own row.
#[test]
fn checkpoints_of_one_database_survive_a_delete_in_another() {
    let (_dir, catalog) = make_catalog();
    catalog.put_checkpoint(&record(2, "launch", 100)).unwrap();
    catalog.put_checkpoint(&record(3, "launch", 200)).unwrap();

    assert!(catalog.delete_checkpoint(doc(3), "launch").unwrap());

    let kept = catalog
        .get_checkpoint(doc(2), "launch")
        .unwrap()
        .expect("the key is scoped by database");
    assert_eq!(kept.created_at, 100);
    assert!(catalog.get_checkpoint(doc(3), "launch").unwrap().is_none());
}

#[test]
fn listing_a_document_excludes_another_database() {
    let (_dir, catalog) = make_catalog();
    catalog.put_checkpoint(&record(2, "a", 1)).unwrap();
    catalog.put_checkpoint(&record(2, "b", 2)).unwrap();
    catalog.put_checkpoint(&record(3, "c", 3)).unwrap();

    let listed: Vec<String> = catalog
        .list_checkpoints(doc(2), 0)
        .unwrap()
        .into_iter()
        .map(|r| r.checkpoint_name)
        .collect();
    assert_eq!(listed, vec!["b".to_string(), "a".to_string()]);
    assert_eq!(catalog.list_checkpoints(doc(3), 0).unwrap().len(), 1);
}

#[test]
fn the_range_delete_stops_at_the_database_boundary() {
    let (_dir, catalog) = make_catalog();
    catalog.put_checkpoint(&record(2, "old", 1)).unwrap();
    catalog.put_checkpoint(&record(3, "old", 1)).unwrap();

    assert_eq!(catalog.delete_checkpoints_before(doc(2), 100).unwrap(), 1);
    assert_eq!(catalog.list_checkpoints(doc(3), 0).unwrap().len(), 1);
}

#[test]
fn the_range_excludes_a_collection_sharing_a_name_prefix() {
    let (_dir, catalog) = make_catalog();
    let mut sibling = record(2, "a", 1);
    sibling.collection = "documents_archive".into();
    catalog.put_checkpoint(&record(2, "a", 1)).unwrap();
    catalog.put_checkpoint(&sibling).unwrap();

    let listed = catalog.list_checkpoints(doc(2), 0).unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].collection, COLLECTION);
}

#[test]
fn a_copy_lands_every_row_under_the_target_database() {
    let (_dir, catalog) = make_catalog();
    catalog.put_checkpoint(&record(2, "a", 1)).unwrap();
    catalog.put_checkpoint(&record(2, "b", 2)).unwrap();

    assert_eq!(
        catalog
            .copy_checkpoints_for_collection(2, 3, TENANT, COLLECTION)
            .unwrap(),
        2
    );
    assert_eq!(catalog.list_checkpoints(doc(3), 0).unwrap().len(), 2);
    assert_eq!(catalog.list_checkpoints(doc(2), 0).unwrap().len(), 2);
    assert_eq!(
        catalog
            .get_checkpoint(doc(3), "a")
            .unwrap()
            .expect("copied row")
            .database_id,
        3
    );
}

#[test]
fn delete_for_collection_removes_only_that_collection() {
    let (_dir, catalog) = make_catalog();
    catalog.put_checkpoint(&record(2, "a", 1)).unwrap();
    catalog.put_checkpoint(&record(2, "b", 2)).unwrap();
    catalog.put_checkpoint(&record(3, "a", 1)).unwrap();

    assert_eq!(
        catalog
            .delete_checkpoints_for_collection(2, TENANT, COLLECTION)
            .unwrap(),
        2
    );
    assert!(catalog.list_checkpoints(doc(2), 0).unwrap().is_empty());
    assert_eq!(catalog.list_checkpoints(doc(3), 0).unwrap().len(), 1);
}

/// `a:b` with checkpoint `v1` and `a` with checkpoint `b:v1` are two rows.
#[test]
fn a_colon_in_a_name_never_reaches_the_row_of_another_document() {
    let (_dir, catalog) = make_catalog();
    let row = |doc_id: &str, name: &str, created_at| CheckpointRecord {
        doc_id: doc_id.to_string(),
        ..record(2, name, created_at)
    };
    let outer = CheckpointDoc::new(2, TENANT, COLLECTION, "a");
    let inner = CheckpointDoc::new(2, TENANT, COLLECTION, "a:b");
    catalog.put_checkpoint(&row("a:b", "v1", 1)).unwrap();

    assert!(catalog.get_checkpoint(outer, "b:v1").unwrap().is_none());
    assert!(!catalog.delete_checkpoint(outer, "b:v1").unwrap());

    catalog.put_checkpoint(&row("a", "b:v1", 2)).unwrap();
    let held = catalog.get_checkpoint(inner, "v1").unwrap().expect("kept");
    assert_eq!(held.created_at, 1);
    assert_eq!(catalog.list_checkpoints(outer, 0).unwrap().len(), 1);
    assert_eq!(catalog.list_checkpoints(inner, 0).unwrap().len(), 1);
}
