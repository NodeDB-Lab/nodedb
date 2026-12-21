use super::*;

fn text_record(name: &str, analyzer: &str) -> StoredIndexRecord {
    StoredIndexRecord {
        database_id: 1,
        tenant_id: 1,
        name: name.into(),
        kind: IndexKind::FullText,
        collection: "docs".into(),
        fields: vec!["body".to_string()],
        is_active: true,
        state: IndexRecordState::Ready,
        analyzer: Some(analyzer.into()),
        fuzzy_default: None,
    }
}

fn check(catalog: &SystemCatalog, records: &[StoredIndexRecord]) -> Result<(), Error> {
    check_destination_analysis(catalog, 1, DatabaseId::new(1), "db", "docs", records)
}

/// The backup's records replace the destination records of their names.
/// The check reads the collection as the restore leaves it, so records
/// that replace every disagreeing record pass, and a destination record
/// the restore leaves in place still counts.
#[test]
fn the_destination_is_checked_as_the_restore_leaves_it() {
    let catalog = SystemCatalog::open_in_memory().unwrap();
    catalog
        .put_index_record(&text_record("a", "german"))
        .unwrap();
    catalog
        .put_index_record(&text_record("b", "german"))
        .unwrap();

    let english = [text_record("a", "english"), text_record("b", "english")];
    check(&catalog, &english).unwrap();
    check(&catalog, &[text_record("a", "german")]).unwrap();

    let err = check(&catalog, &[text_record("a", "english")]).unwrap_err();
    assert!(err.to_string().contains("german"), "b stays german: {err}");

    catalog
        .put_index_record(&text_record("c", "german"))
        .unwrap();
    assert!(
        check(&catalog, &english).is_err(),
        "c stays german and the backup does not replace it"
    );
}
