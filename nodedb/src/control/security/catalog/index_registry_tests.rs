use super::super::index_record::{IndexKind, StoredIndexRecord};
use super::*;
use tempfile::TempDir;

fn catalog() -> (SystemCatalog, TempDir) {
    let tmp = TempDir::new().expect("tempdir");
    let catalog = SystemCatalog::open(&tmp.path().join("system.redb")).expect("open catalog");
    (catalog, tmp)
}

fn record(name: &str, collection: &str, kind: IndexKind) -> StoredIndexRecord {
    StoredIndexRecord {
        database_id: 0,
        tenant_id: 1,
        name: name.to_string(),
        kind,
        collection: collection.to_string(),
        fields: vec!["embedding".to_string()],
        is_active: true,
        state: crate::control::security::catalog::IndexRecordState::Ready,
        analyzer: None,
        fuzzy_default: None,
    }
}

#[test]
fn put_get_delete_round_trip() {
    let (catalog, _tmp) = catalog();
    let rec = record("idx_a", "docs", IndexKind::Vector);
    catalog.put_index_record(&rec).unwrap();
    assert_eq!(catalog.get_index_record(0, 1, "idx_a").unwrap(), Some(rec));
    assert!(catalog.delete_index_record(0, 1, "idx_a").unwrap());
    assert_eq!(catalog.get_index_record(0, 1, "idx_a").unwrap(), None);
    assert!(!catalog.delete_index_record(0, 1, "idx_a").unwrap());
}

#[test]
fn listing_is_scoped_to_database_and_tenant() {
    let (catalog, _tmp) = catalog();
    catalog
        .put_index_record(&record("idx_a", "docs", IndexKind::Vector))
        .unwrap();
    let mut other_tenant = record("idx_b", "docs", IndexKind::Secondary);
    other_tenant.tenant_id = 2;
    catalog.put_index_record(&other_tenant).unwrap();
    let mut other_db = record("idx_c", "docs", IndexKind::Secondary);
    other_db.database_id = 7;
    catalog.put_index_record(&other_db).unwrap();

    let listed = catalog.list_index_records(0, 1).unwrap();
    assert_eq!(listed.len(), 1, "{listed:?}");
    assert_eq!(listed[0].name, "idx_a");
    assert_eq!(catalog.list_all_index_records().unwrap().len(), 3);
}

#[test]
fn index_collection_resolves_only_the_matching_visible_kind() {
    let (catalog, _tmp) = catalog();
    catalog
        .put_index_record(&record("board", "scores", IndexKind::Sorted))
        .unwrap();

    assert_eq!(
        catalog
            .index_collection(0, 1, "board", IndexKind::Sorted)
            .unwrap(),
        Some("scores".to_string())
    );
    // A different kind under the same name is not this index.
    assert_eq!(
        catalog
            .index_collection(0, 1, "board", IndexKind::Vector)
            .unwrap(),
        None
    );
    // An unknown name resolves to nothing.
    assert_eq!(
        catalog
            .index_collection(0, 1, "missing", IndexKind::Sorted)
            .unwrap(),
        None
    );
    // A soft-dropped collection hides its indexes from resolution.
    catalog
        .set_index_records_active_for_collection(0, 1, "scores", false)
        .unwrap();
    assert_eq!(
        catalog
            .index_collection(0, 1, "board", IndexKind::Sorted)
            .unwrap(),
        None
    );
}

#[test]
fn collection_scoped_activation_and_removal() {
    let (catalog, _tmp) = catalog();
    catalog
        .put_index_record(&record("idx_a", "docs", IndexKind::Vector))
        .unwrap();
    catalog
        .put_index_record(&record("idx_b", "docs", IndexKind::FullText))
        .unwrap();
    catalog
        .put_index_record(&record("idx_c", "other", IndexKind::Secondary))
        .unwrap();

    assert_eq!(
        catalog
            .set_index_records_active_for_collection(0, 1, "docs", false)
            .unwrap(),
        2
    );
    let inactive: Vec<_> = catalog
        .list_index_records_for_collection(0, 1, "docs")
        .unwrap();
    assert!(inactive.iter().all(|r| !r.is_active));
    assert!(
        catalog
            .get_index_record(0, 1, "idx_c")
            .unwrap()
            .expect("other collection untouched")
            .is_active
    );

    assert_eq!(
        catalog
            .delete_index_records_for_collection(0, 1, "docs")
            .unwrap(),
        2
    );
    assert_eq!(catalog.list_index_records(0, 1).unwrap().len(), 1);
}
