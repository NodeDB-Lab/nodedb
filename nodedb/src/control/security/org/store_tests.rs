use super::*;

#[test]
fn create_and_get_org() {
    let store = OrgStore::new();
    store.create_org("acme", "Acme Corp", 1).unwrap();
    let org = store.get("acme").unwrap();
    assert_eq!(org.name, "Acme Corp");
    assert_eq!(org.status, "active");
}

#[test]
fn set_org_status() {
    let store = OrgStore::new();
    store.create_org("acme", "Acme", 1).unwrap();
    assert!(store.is_active("acme"));

    store.set_status("acme", "suspended").unwrap();
    assert!(!store.is_active("acme"));
}

#[test]
fn membership() {
    let store = OrgStore::new();
    store.create_org("acme", "Acme", 1).unwrap();
    store.add_member("acme", "user_42", "member").unwrap();
    store.add_member("acme", "user_99", "admin").unwrap();

    assert_eq!(store.members_of("acme").len(), 2);
    assert_eq!(store.orgs_for_user("user_42"), vec!["acme"]);

    store.remove_member("acme", "user_42").unwrap();
    assert_eq!(store.members_of("acme").len(), 1);
}

#[test]
fn ensure_org_idempotent() {
    let store = OrgStore::new();
    store.ensure_org("acme", 1).unwrap();
    store.ensure_org("acme", 1).unwrap(); // No error.
    assert_eq!(store.count(), 1);
}

#[test]
fn orgs_for_user_returns_exactly_users_orgs() {
    let store = OrgStore::new();
    store.create_org("acme", "Acme", 1).unwrap();
    store.create_org("globex", "Globex", 1).unwrap();
    store.add_member("acme", "user_1", "member").unwrap();

    assert_eq!(store.orgs_for_user("user_1"), vec!["acme"]);
    assert!(store.orgs_for_user("nobody").is_empty());
}

#[test]
fn orgs_for_user_multiple_orgs() {
    let store = OrgStore::new();
    store.create_org("acme", "Acme", 1).unwrap();
    store.create_org("globex", "Globex", 1).unwrap();
    store.create_org("initech", "Initech", 1).unwrap();
    store.add_member("acme", "user_1", "member").unwrap();
    store.add_member("globex", "user_1", "admin").unwrap();

    let mut orgs = store.orgs_for_user("user_1");
    orgs.sort();
    assert_eq!(orgs, vec!["acme", "globex"]);
    // Not a member of initech.
    assert!(
        !store
            .orgs_for_user("user_1")
            .contains(&"initech".to_string())
    );
}

#[test]
fn removing_membership_drops_it_from_reverse_index() {
    let store = OrgStore::new();
    store.create_org("acme", "Acme", 1).unwrap();
    store.add_member("acme", "user_1", "member").unwrap();
    assert_eq!(store.orgs_for_user("user_1"), vec!["acme"]);

    store.remove_member("acme", "user_1").unwrap();
    assert!(store.orgs_for_user("user_1").is_empty());
}

#[test]
fn dropping_org_drops_its_memberships_from_reverse_index() {
    let store = OrgStore::new();
    store.create_org("acme", "Acme", 1).unwrap();
    store.create_org("globex", "Globex", 1).unwrap();
    store.add_member("acme", "user_1", "member").unwrap();
    store.add_member("globex", "user_1", "admin").unwrap();

    store.drop_org("acme").unwrap();

    assert_eq!(store.orgs_for_user("user_1"), vec!["globex"]);
    assert!(store.members_of("acme").is_empty());
}

#[test]
fn reload_from_catalog_rebuilds_reverse_index() {
    let dir = tempfile::TempDir::new().expect("create temp dir");
    let db_path = dir.path().join("orgs.redb");

    {
        let catalog = SystemCatalog::open(&db_path).expect("open catalog");
        let store = OrgStore::open(catalog).expect("open store");
        store.create_org("acme", "Acme", 1).unwrap();
        store.add_member("acme", "user_1", "member").unwrap();
        store.add_member("acme", "user_2", "admin").unwrap();
    }

    // Fresh OrgStore over the same catalog simulates a process restart:
    // `members` is repopulated from disk, and the reverse index MUST be
    // rebuilt alongside it, not left empty.
    let catalog = SystemCatalog::open(&db_path).expect("reopen catalog");
    let reloaded = OrgStore::open(catalog).expect("reopen store");

    assert_eq!(reloaded.orgs_for_user("user_1"), vec!["acme"]);
    assert_eq!(reloaded.orgs_for_user("user_2"), vec!["acme"]);
    assert_eq!(reloaded.members_of("acme").len(), 2);
}

#[test]
fn two_users_in_same_org_do_not_leak_into_each_other() {
    let store = OrgStore::new();
    store.create_org("acme", "Acme", 1).unwrap();
    store.add_member("acme", "user_1", "member").unwrap();
    store.add_member("acme", "user_2", "admin").unwrap();

    assert_eq!(store.orgs_for_user("user_1"), vec!["acme"]);
    assert_eq!(store.orgs_for_user("user_2"), vec!["acme"]);

    store.remove_member("acme", "user_1").unwrap();
    assert!(store.orgs_for_user("user_1").is_empty());
    // user_2's membership is untouched.
    assert_eq!(store.orgs_for_user("user_2"), vec!["acme"]);
}

/// A second create leaves the stored org as the operator set it.
#[test]
fn creating_an_existing_org_changes_nothing() {
    let store = OrgStore::new();
    assert!(store.create_org("acme", "Acme", 2).unwrap());
    store.set_status("acme", "suspended").unwrap();
    assert!(!store.create_org("acme", "Other", 3).unwrap());
    let org = store.get("acme").unwrap();
    assert_eq!(org.status, "suspended");
    assert_eq!(org.tenant_id, 2);
    assert_eq!(org.name, "Acme");
}

#[test]
fn set_status_rate_limit_and_quota_update_only_after_persist() {
    let dir = tempfile::TempDir::new().expect("create temp dir");
    let db_path = dir.path().join("orgs_mutate.redb");

    {
        let catalog = SystemCatalog::open(&db_path).expect("open catalog");
        let store = OrgStore::open(catalog).expect("open store");
        store.create_org("acme", "Acme", 1).unwrap();
        assert!(store.set_status("acme", "suspended").unwrap());
        assert!(store.set_rate_limit("acme", 250).unwrap());
        assert!(store.set_quota("acme", Some(1024), Some(10)).unwrap());
        let org = store.get("acme").unwrap();
        assert_eq!(org.status, "suspended");
        assert_eq!(org.rate_limit_qps, 250);
        assert_eq!(org.quota_max_storage, 1024);
        assert_eq!(org.quota_max_members, 10);
        assert!(!store.set_status("missing", "suspended").unwrap());
    }

    let catalog = SystemCatalog::open(&db_path).expect("reopen catalog");
    let reloaded = OrgStore::open(catalog).expect("reopen store");
    assert_eq!(reloaded.get("acme").unwrap().status, "suspended");
}

#[test]
fn catalog_write_error_leaves_in_memory_org_unchanged() {
    let catalog = SystemCatalog::open_in_memory().unwrap();
    let store = OrgStore::open(catalog.clone()).unwrap();
    store.create_org("acme", "Acme", 1).unwrap();

    catalog.fail_next_org_write_for_test();
    assert!(store.set_status("acme", "suspended").is_err());
    assert!(store.is_active("acme"));
    assert_eq!(store.get("acme").unwrap().status, "active");
    assert_eq!(catalog.get_org("acme").unwrap().unwrap().status, "active");

    catalog.fail_next_org_write_for_test();
    assert!(store.set_rate_limit("acme", 250).is_err());
    assert_eq!(store.get("acme").unwrap().rate_limit_qps, 0);

    catalog.fail_next_org_write_for_test();
    assert!(store.set_quota("acme", Some(1024), Some(10)).is_err());
    let org = store.get("acme").unwrap();
    assert_eq!(org.quota_max_storage, 0);
    assert_eq!(org.quota_max_members, 0);

    assert!(!store.set_status("missing", "suspended").unwrap());
    assert!(!store.set_rate_limit("missing", 100).unwrap());
    assert!(!store.set_quota("missing", Some(1), Some(1)).unwrap());

    assert!(store.set_status("acme", "suspended").unwrap());
    assert!(!store.is_active("acme"));
    assert_eq!(
        catalog.get_org("acme").unwrap().unwrap().status,
        "suspended"
    );
}
