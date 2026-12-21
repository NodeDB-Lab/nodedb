use super::*;
use crate::control::security::catalog::StoredCollection;

const TENANT: u64 = 7;

/// A plan names a collection of a non-default database by its qualified
/// name. The check still finds the row, so a stale plan draws a mismatch.
#[test]
fn a_qualified_name_is_fenced_against_its_catalog_row() {
    let database = DatabaseId::new(9);
    let catalog = SystemCatalog::open_in_memory().expect("in-memory catalog");
    let mut stored = StoredCollection::stamped_for_test(TENANT, "orders", "owner");
    stored.descriptor_version = 4;
    catalog
        .put_collection(database, &stored)
        .expect("store collection");

    let check_at = |version: u64| {
        check_descriptor_versions(&catalog, database, TENANT, [("9/orders", version)])
    };
    assert!(check_at(4).is_ok());
    assert!(matches!(
        check_at(3),
        Err(DescriptorCheckError::VersionMismatch {
            actual_version: 4,
            ..
        })
    ));
}

fn catalog_with(collections: &[(&str, u64)]) -> SystemCatalog {
    let catalog = SystemCatalog::open_in_memory().expect("in-memory catalog");
    for (name, version) in collections {
        let mut stored = StoredCollection::stamped_for_test(TENANT, name, "owner");
        stored.descriptor_version = *version;
        catalog
            .put_collection(DatabaseId::DEFAULT, &stored)
            .expect("store collection");
    }
    catalog
}

fn check(catalog: &SystemCatalog, entries: &[(&str, u64)]) -> Result<(), DescriptorCheckError> {
    check_descriptor_versions(
        catalog,
        DatabaseId::DEFAULT,
        TENANT,
        entries.iter().map(|(name, version)| (*name, *version)),
    )
}

#[test]
fn matching_version_passes() {
    let catalog = catalog_with(&[("orders", 4)]);
    assert!(check(&catalog, &[("orders", 4)]).is_ok());
}

/// A pseudo entry (permission-tree / RLS tenant version, folded into
/// `GatewayVersionSet` by `with_extra`) names no real catalog descriptor,
/// so it is never compared here — regardless of its value.
#[test]
fn pseudo_entry_is_skipped_regardless_of_value() {
    let catalog = catalog_with(&[("orders", 4)]);
    assert!(check(&catalog, &[("orders", 4), ("\0__rls_version::7", 999)]).is_ok());
}

#[test]
fn stale_version_is_refused_with_both_versions() {
    let catalog = catalog_with(&[("orders", 5)]);
    match check(&catalog, &[("orders", 4)]) {
        Err(DescriptorCheckError::VersionMismatch {
            collection,
            expected_version,
            actual_version,
        }) => {
            assert_eq!(collection, "orders");
            assert_eq!(expected_version, 4);
            assert_eq!(actual_version, 5);
        }
        other => panic!("expected VersionMismatch, got {other:?}"),
    }
}

#[test]
fn unstamped_catalog_version_compares_as_one() {
    let catalog = catalog_with(&[("orders", 0)]);
    assert!(check(&catalog, &[("orders", 1)]).is_ok());
    assert!(matches!(
        check(&catalog, &[("orders", 0)]),
        Err(DescriptorCheckError::VersionMismatch {
            actual_version: 1,
            ..
        })
    ));
}

#[test]
fn absent_collection_at_version_zero_passes() {
    let catalog = catalog_with(&[]);
    assert!(check(&catalog, &[("orders", 0)]).is_ok());
}

#[test]
fn absent_collection_at_bound_version_is_refused() {
    let catalog = catalog_with(&[]);
    assert!(matches!(
        check(&catalog, &[("orders", 3)]),
        Err(DescriptorCheckError::VersionMismatch {
            actual_version: 0,
            ..
        })
    ));
}

#[test]
fn every_entry_is_compared() {
    let catalog = catalog_with(&[("orders", 2), ("users", 9)]);
    assert!(check(&catalog, &[("orders", 2), ("users", 9)]).is_ok());
    assert!(matches!(
        check(&catalog, &[("orders", 2), ("users", 8)]),
        Err(DescriptorCheckError::VersionMismatch { .. })
    ));
}

#[test]
fn mismatch_maps_to_retryable_schema_changed() {
    let err = crate::Error::from(DescriptorCheckError::VersionMismatch {
        collection: "orders".into(),
        expected_version: 1,
        actual_version: 2,
    });
    match err {
        crate::Error::RetryableSchemaChanged { descriptor } => {
            assert_eq!(descriptor, "orders");
        }
        other => panic!("expected RetryableSchemaChanged, got {other:?}"),
    }
}

#[test]
fn lookup_failure_maps_to_internal() {
    let err = crate::Error::from(DescriptorCheckError::CatalogLookup {
        collection: "orders".into(),
        detail: "redb closed".into(),
    });
    assert!(matches!(err, crate::Error::Internal { .. }));
}
