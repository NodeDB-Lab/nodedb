use super::*;

/// The catalog refuses an unstamped row by name and writes nothing. A
/// stamped row commits with its own incarnation.
#[test]
fn an_unstamped_row_is_refused() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let catalog = SystemCatalog::open(&tmp.path().join("system.redb")).expect("open");

    let unstamped = StoredCollection::new(1, "orders", "admin");
    for refused in [
        catalog.put_collection(DatabaseId::DEFAULT, &unstamped),
        catalog
            .put_collection_if_absent(DatabaseId::DEFAULT, &unstamped)
            .map(|_| ()),
    ] {
        assert!(
            matches!(
                refused,
                Err(crate::Error::CollectionUnstamped { ref name, .. }) if name == "orders"
            ),
            "{refused:?}"
        );
    }
    assert!(
        catalog
            .get_committed_collection(DatabaseId::DEFAULT, 1, "orders")
            .expect("read")
            .is_none()
    );

    let stamped = StoredCollection::stamped_for_test(1, "orders", "admin");
    catalog
        .put_collection(DatabaseId::DEFAULT, &stamped)
        .expect("a stamped row commits");
    let row = catalog
        .get_committed_collection(DatabaseId::DEFAULT, 1, "orders")
        .expect("read")
        .expect("row");
    assert_eq!(row.incarnation, stamped.incarnation);
    assert_eq!(row.descriptor_version, 1);
}
