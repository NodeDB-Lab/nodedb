use super::*;

fn open_catalog() -> (tempfile::TempDir, SystemCatalog) {
    let dir = tempfile::tempdir().unwrap();
    let cat = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();
    (dir, cat)
}

#[test]
fn hwm_fresh_is_zero() {
    let (_dir, cat) = open_catalog();
    assert_eq!(cat.get_database_hwm().unwrap(), 0);
}

#[test]
fn hwm_put_get_roundtrip() {
    let (_dir, cat) = open_catalog();
    cat.put_database_hwm(1024).unwrap();
    assert_eq!(cat.get_database_hwm().unwrap(), 1024);
    cat.put_database_hwm(9999).unwrap();
    assert_eq!(cat.get_database_hwm().unwrap(), 9999);
}

#[test]
fn reserve_state_roundtrip_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("system.redb");
    {
        let cat = SystemCatalog::open(&path).unwrap();
        assert_eq!(cat.get_database_reserve_index().unwrap(), 0);
        cat.put_database_reserve_state(1030, 77).unwrap();
    }
    let cat = SystemCatalog::open(&path).unwrap();
    assert_eq!(cat.get_database_hwm().unwrap(), 1030);
    assert_eq!(cat.get_database_reserve_index().unwrap(), 77);
}

/// Opening a catalog must leave the default database resolvable.
///
/// Every fail-closed database lookup — the native handshake among them —
/// refuses a session whose database is absent, so a freshly opened catalog
/// that had not bootstrapped answered every new native session with
/// `3D000 selected database does not exist`.
#[test]
fn open_bootstraps_the_default_database() {
    let (_dir, cat) = open_catalog();
    assert!(!cat.databases_is_empty().unwrap());
    let desc = cat.get_database(DatabaseId::DEFAULT).unwrap().unwrap();
    assert_eq!(desc.name, "default");
    assert_eq!(desc.id, DatabaseId::DEFAULT);
}

#[test]
fn bootstrap_inserts_default_into_an_empty_catalog() {
    let dir = tempfile::tempdir().unwrap();
    let cat = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();
    cat.delete_database(DatabaseId::DEFAULT).unwrap();
    assert!(cat.databases_is_empty().unwrap());

    cat.bootstrap_default_database().unwrap();
    assert!(!cat.databases_is_empty().unwrap());
    let desc = cat.get_database(DatabaseId::DEFAULT).unwrap().unwrap();
    assert_eq!(desc.name, "default");
    assert_eq!(desc.id, DatabaseId::DEFAULT);
}

#[test]
fn bootstrap_is_idempotent() {
    let (_dir, cat) = open_catalog();
    cat.bootstrap_default_database().unwrap();
    cat.bootstrap_default_database().unwrap();
    let dbs = cat.list_databases().unwrap();
    assert_eq!(dbs.len(), 1);
}

#[test]
fn put_then_get_roundtrip() {
    let (_dir, cat) = open_catalog();
    cat.bootstrap_default_database().unwrap();
    let desc = cat.get_database(DatabaseId::DEFAULT).unwrap().unwrap();
    assert_eq!(desc.name, "default");
    let by_name = cat.get_database_id_by_name("default").unwrap();
    assert_eq!(by_name, Some(DatabaseId::DEFAULT));
}

#[test]
fn missing_returns_none() {
    let (_dir, cat) = open_catalog();
    assert!(cat.get_database(DatabaseId::new(999)).unwrap().is_none());
    assert!(cat.get_database_id_by_name("ghost").unwrap().is_none());
}

#[test]
fn rename_updates_reverse_lookup() {
    let (_dir, cat) = open_catalog();
    cat.bootstrap_default_database().unwrap();
    let mut desc = cat.get_database(DatabaseId::DEFAULT).unwrap().unwrap();
    desc.name = "renamed_default".to_string();
    cat.put_database(&desc).unwrap();

    assert!(cat.get_database_id_by_name("default").unwrap().is_none());
    assert_eq!(
        cat.get_database_id_by_name("renamed_default").unwrap(),
        Some(DatabaseId::DEFAULT)
    );
}

#[test]
fn delete_is_idempotent() {
    let (_dir, cat) = open_catalog();
    cat.bootstrap_default_database().unwrap();
    cat.delete_database(DatabaseId::DEFAULT).unwrap();
    assert!(cat.get_database(DatabaseId::DEFAULT).unwrap().is_none());
    assert!(cat.get_database_id_by_name("default").unwrap().is_none());
    // second delete is a no-op
    cat.delete_database(DatabaseId::DEFAULT).unwrap();
}
