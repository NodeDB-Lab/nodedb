use super::super::auth_types::StoredUser;
use super::*;

#[test]
fn open_and_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("system.redb");
    let catalog = SystemCatalog::open(&path).unwrap();

    let user = StoredUser {
        user_id: 1,
        username: "alice".into(),
        tenant_id: 1,
        password_hash: "$argon2id$test".into(),
        scram_salt: vec![1, 2, 3, 4],
        scram_salted_password: vec![5, 6, 7, 8],
        roles: vec!["readwrite".into()],
        is_superuser: false,
        is_active: true,
        is_service_account: false,
        created_at: 0,
        updated_at: 0,
        password_expires_at: 0,
        must_change_password: false,
        password_changed_at: 0,
        default_database_id: 0,
        accessible_databases: vec![],
        superuser_since: 0,
    };

    catalog.put_user(&user).unwrap();

    let loaded = catalog.load_all_users().unwrap();
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].username, "alice");
    assert_eq!(loaded[0].tenant_id, 1);
}

#[test]
fn delete_user() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();

    let user = StoredUser {
        user_id: 1,
        username: "bob".into(),
        tenant_id: 1,
        password_hash: "hash".into(),
        scram_salt: vec![],
        scram_salted_password: vec![],
        roles: vec![],
        is_superuser: false,
        is_active: true,
        is_service_account: false,
        created_at: 0,
        updated_at: 0,
        password_expires_at: 0,
        must_change_password: false,
        password_changed_at: 0,
        default_database_id: 0,
        accessible_databases: vec![],
        superuser_since: 0,
    };

    catalog.put_user(&user).unwrap();
    catalog.delete_user("bob").unwrap();

    let loaded = catalog.load_all_users().unwrap();
    assert!(loaded.is_empty());
}

#[test]
fn bootstrap_creates_every_registered_table() {
    // A fresh catalog must already contain every table in the
    // bootstrap registry, so boot-time readers (integrity walk,
    // continuous-aggregate replay, …) open existing empty tables
    // instead of hitting "table does not exist". Re-opening each
    // entry read-only fails with `TableDoesNotExist` if the
    // init path ever stopped iterating the registry.
    let dir = tempfile::tempdir().unwrap();
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();
    let txn = catalog.db.begin_read().unwrap();
    for table in super::super::bootstrap_tables::BOOTSTRAP_TABLES {
        (table.probe)(&txn)
            .unwrap_or_else(|e| panic!("table `{}` missing after bootstrap: {e}", table.label));
    }
}

#[test]
fn reading_a_bootstrapped_catalog_does_not_mutate_the_file() {
    // A boot that only *reads* the catalog must not rewrite
    // `system.redb`: operators verify a catalog (or a backup of one)
    // by hash, and a boot that later fails its integrity check must
    // not already have mutated persistent catalog state on its way
    // out.
    //
    // This cannot be delivered by a read-write handle. redb commits
    // its allocator state table when a `Database` drops (so the next
    // open can skip a full repair), which stamps the god byte at
    // offset 9 regardless of whether the caller wrote anything. The
    // read-only handle wraps `redb::ReadOnlyDatabase`, which never
    // writes — so read-only boots take that, and this test pins the
    // guarantee to it.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("system.redb");

    // Bootstrap once so the file reaches steady state.
    drop(SystemCatalog::open(&path).unwrap());
    let before = std::fs::read(&path).unwrap();

    // A pure "bring the catalog up to read it" boot. Must not touch a byte.
    let catalog = super::super::ReadOnlySystemCatalog::open(&path)
        .expect("cleanly-closed catalog opens read-only")
        .expect("catalog file exists");
    catalog.list_databases().unwrap();
    drop(catalog);
    let after = std::fs::read(&path).unwrap();

    let first_diff = before
        .iter()
        .zip(after.iter())
        .position(|(a, b)| a != b)
        .map(|i| i.to_string())
        .unwrap_or_else(|| "len".to_string());
    assert!(
        before == after,
        "a read-only catalog open rewrote system.redb (len {} → {}, \
         first differing offset: {first_diff}): read-only boots must \
         leave the file byte-identical so it stays verifiable by hash.",
        before.len(),
        after.len(),
    );
}

#[test]
fn read_write_open_reports_repair_needed_state_to_read_only_callers() {
    // The read-only handle refuses a catalog that was not cleanly
    // closed rather than silently repairing it (repair writes). A
    // cleanly-closed catalog must open read-only.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("system.redb");
    drop(SystemCatalog::open(&path).unwrap());

    assert!(
        super::super::ReadOnlySystemCatalog::open(&path)
            .expect("clean catalog opens read-only")
            .is_some()
    );

    // No file at all is "nothing to load", not an error.
    let missing = dir.path().join("absent.redb");
    assert!(
        super::super::ReadOnlySystemCatalog::open(&missing)
            .unwrap()
            .is_none()
    );
}

#[test]
fn next_user_id_persists() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("system.redb");

    {
        let catalog = SystemCatalog::open(&path).unwrap();
        assert_eq!(catalog.load_next_user_id().unwrap(), 1);
        catalog.save_next_user_id(42).unwrap();
    }

    let catalog = SystemCatalog::open(&path).unwrap();
    assert_eq!(catalog.load_next_user_id().unwrap(), 42);
}

#[test]
fn survives_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("system.redb");

    {
        let catalog = SystemCatalog::open(&path).unwrap();
        catalog
            .put_user(&StoredUser {
                user_id: 5,
                username: "persistent".into(),
                tenant_id: 3,
                password_hash: "hash".into(),
                scram_salt: vec![1],
                scram_salted_password: vec![2],
                roles: vec!["readonly".into(), "monitor".into()],
                is_superuser: false,
                is_active: true,
                is_service_account: false,
                created_at: 0,
                updated_at: 0,
                password_expires_at: 0,
                must_change_password: false,
                password_changed_at: 0,
                default_database_id: 0,
                accessible_databases: vec![],
                superuser_since: 0,
            })
            .unwrap();
    }

    let catalog = SystemCatalog::open(&path).unwrap();
    let users = catalog.load_all_users().unwrap();
    assert_eq!(users.len(), 1);
    assert_eq!(users[0].username, "persistent");
    assert_eq!(users[0].user_id, 5);
    assert_eq!(users[0].roles, vec!["readonly", "monitor"]);
}
