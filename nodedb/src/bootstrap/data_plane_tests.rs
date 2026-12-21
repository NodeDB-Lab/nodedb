use super::*;

/// Every loader against one catalog path, as `seed: outcome`.
fn every_seed(path: &std::path::Path) -> Vec<(&'static str, Result<(), CatalogSeedError>)> {
    vec![
        ("crs", load_crs_set_seed_at(path).map(|_| ())),
        ("array", load_array_catalog_at(path).map(|_| ())),
        ("doc", load_doc_config_registry_at(path).map(|_| ())),
        (
            "dropped_doc",
            load_dropped_doc_config_registry_at(path).map(|_| ()),
        ),
        ("vector", load_vector_index_param_seed_at(path).map(|_| ())),
        ("columnar", load_columnar_schema_seed_at(path).map(|_| ())),
    ]
}

/// A first boot has no catalog file. Every seed is empty and boot goes on.
#[test]
fn an_absent_catalog_seeds_every_loader_empty() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("system.redb");

    for (seed, outcome) in every_seed(&path) {
        assert!(outcome.is_ok(), "{seed}: a first boot goes on: {outcome:?}");
    }
    assert!(load_doc_config_registry_at(&path).expect("doc").is_empty());
    assert!(
        load_vector_index_param_seed_at(&path)
            .expect("vector")
            .is_empty()
    );
    assert!(
        load_columnar_schema_seed_at(&path)
            .expect("columnar")
            .is_empty()
    );
}

/// A catalog with no rows is a real catalog with nothing to seed.
#[test]
fn an_empty_catalog_seeds_every_loader() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("system.redb");
    drop(crate::control::security::catalog::SystemCatalog::open(&path).expect("catalog"));

    for (seed, outcome) in every_seed(&path) {
        assert!(outcome.is_ok(), "{seed}: {outcome:?}");
    }
}

/// A catalog that does not open stops boot in every loader. An empty seed
/// looks like a first boot, and hides what the catalog declares.
#[test]
fn a_catalog_that_does_not_open_refuses_boot_in_every_loader() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("system.redb");
    std::fs::write(&path, vec![0xAB; 8192]).expect("write garbage catalog");

    for (seed, outcome) in every_seed(&path) {
        let error = outcome.expect_err(seed);
        assert!(
            matches!(error, CatalogSeedError::CatalogOpen { .. }),
            "{seed}: {error}"
        );
        let message = error.to_string();
        assert!(message.contains("system.redb"), "names the file: {message}");
        assert!(
            message.contains("did not open"),
            "names the cause: {message}"
        );
        assert!(
            message.contains("then start again"),
            "names the action: {message}"
        );
        assert!(matches!(
            crate::Error::from(error),
            crate::Error::Config { .. }
        ));
    }
}

/// A catalog whose collections do not read refuses the seed.
struct UnreadableCollections;

impl crate::bootstrap::constraint_reconcile::CollectionSource for UnreadableCollections {
    fn list_database_ids(&self) -> crate::Result<Vec<DatabaseId>> {
        Ok(Vec::new())
    }

    fn collections_in(
        &self,
        _database_id: DatabaseId,
    ) -> crate::Result<Vec<crate::control::security::catalog::StoredCollection>> {
        Err(crate::Error::Internal {
            detail: "collections table unreadable".into(),
        })
    }

    fn collections_for_tenant(
        &self,
        _database_id: DatabaseId,
        _tenant_id: u64,
    ) -> crate::Result<Vec<crate::control::security::catalog::StoredCollection>> {
        Ok(Vec::new())
    }

    fn index_records_for_tenant(
        &self,
        _database_id: DatabaseId,
        _tenant_id: u64,
    ) -> crate::Result<Vec<crate::control::security::catalog::StoredIndexRecord>> {
        Ok(Vec::new())
    }

    fn index_records_for_collection(
        &self,
        _database_id: DatabaseId,
        _tenant_id: u64,
        _collection: &str,
    ) -> crate::Result<Vec<crate::control::security::catalog::StoredIndexRecord>> {
        Ok(Vec::new())
    }
}

#[test]
fn a_read_error_after_the_open_is_an_error() {
    assert!(load_doc_config_registry_from(&UnreadableCollections).is_err());
}

#[test]
fn a_load_error_names_the_seed_file_and_action() {
    let error = CatalogSeedError::load(
        "columnar schemas",
        std::path::Path::new("/data/system.redb"),
        crate::Error::Internal {
            detail: "table unreadable".into(),
        },
    );
    let message = error.to_string();
    for part in [
        "columnar schemas",
        "/data/system.redb",
        "table unreadable",
        "then start again",
    ] {
        assert!(message.contains(part), "{part}: {message}");
    }
}

/// A read error refuses the array seed.
#[test]
fn the_array_registration_reports_a_read_error() {
    let mut registry = ArrayCatalog::new();
    let failed = crate::control::array_catalog::persist::register_loaded(
        &mut registry,
        Err(crate::Error::Internal {
            detail: "arrays table unreadable".into(),
        }),
    );
    assert!(failed.is_err());
    crate::control::array_catalog::persist::register_loaded(&mut registry, Ok(Vec::new()))
        .expect("nothing to register");
}

#[test]
fn a_timeseries_collection_seeds_no_columnar_engine() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("system.redb");
    {
        let catalog =
            crate::control::security::catalog::SystemCatalog::open(&path).expect("catalog");
        let mut coll = crate::control::security::catalog::StoredCollection::stamped_for_test(
            1, "metrics", "admin",
        );
        coll.collection_type = nodedb_types::CollectionType::timeseries("ts", "1h");
        coll.fields = vec![("ts".into(), "TIMESTAMP".into())];
        catalog
            .put_collection(crate::types::DatabaseId::DEFAULT, &coll)
            .expect("seed collection");
    }

    assert!(
        load_columnar_schema_seed_at(&path)
            .expect("columnar")
            .is_empty()
    );
}
