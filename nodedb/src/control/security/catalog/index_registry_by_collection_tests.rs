use super::super::index_record::{IndexKind, IndexRecordState};
use super::*;
use tempfile::TempDir;

fn catalog() -> (SystemCatalog, TempDir) {
    let tmp = TempDir::new().expect("tempdir");
    let catalog = SystemCatalog::open(&tmp.path().join("system.redb")).expect("open catalog");
    (catalog, tmp)
}

fn record(name: &str, collection: &str) -> StoredIndexRecord {
    StoredIndexRecord {
        database_id: 0,
        tenant_id: 1,
        name: name.to_string(),
        kind: IndexKind::FullText,
        collection: collection.to_string(),
        fields: vec!["body".to_string()],
        is_active: true,
        state: IndexRecordState::Ready,
        analyzer: None,
        fuzzy_default: None,
    }
}

fn names_of(catalog: &SystemCatalog, collection: &str) -> Vec<String> {
    catalog
        .list_committed_index_records_for_collection(0, 1, collection)
        .expect("list")
        .into_iter()
        .map(|r| r.name)
        .collect()
}

#[test]
fn a_collection_scan_reads_only_its_own_records() {
    let (catalog, _tmp) = catalog();
    for (name, collection) in [("a", "doc"), ("b", "docs"), ("c", "doc"), ("d", "zeta")] {
        catalog
            .put_index_record(&record(name, collection))
            .expect("put");
    }
    let mut other_tenant = record("e", "doc");
    other_tenant.tenant_id = 2;
    catalog.put_index_record(&other_tenant).expect("put");

    assert_eq!(names_of(&catalog, "doc"), vec!["a", "c"]);
    assert_eq!(names_of(&catalog, "docs"), vec!["b"]);
    assert!(names_of(&catalog, "missing").is_empty());
}

#[test]
fn a_rewrite_and_a_delete_move_the_collection_key() {
    let (catalog, _tmp) = catalog();
    catalog.put_index_record(&record("a", "doc")).expect("put");
    catalog
        .put_index_record(&record("a", "notes"))
        .expect("rewrite");
    assert!(names_of(&catalog, "doc").is_empty());
    assert_eq!(names_of(&catalog, "notes"), vec!["a"]);

    assert!(catalog.delete_index_record(0, 1, "a").expect("delete"));
    assert!(names_of(&catalog, "notes").is_empty());
}
