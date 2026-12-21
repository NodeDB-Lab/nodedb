use super::*;
use crate::control::security::predicate::PolicyMode;

pub(super) fn make_policy(name: &str, collection: &str, policy_type: PolicyType) -> RlsPolicy {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    RlsPolicy {
        name: name.into(),
        collection: collection.into(),
        display_collection: collection.into(),
        tenant_id: 1,
        policy_type,
        compiled_predicate: None,
        mode: PolicyMode::default(),
        on_deny: Default::default(),
        enabled: true,
        created_by: "admin".into(),
        created_at: now,
    }
}

#[test]
fn create_and_query_policy() {
    let store = RlsPolicyStore::new();
    store
        .create_policy(make_policy("read_own", "users", PolicyType::Read))
        .unwrap();

    let read = store.read_policies(1, "users");
    assert_eq!(read.len(), 1);
    assert_eq!(read[0].name, "read_own");

    let write = store.write_policies(1, "users");
    assert!(write.is_empty());
}

#[test]
fn drop_policy() {
    let store = RlsPolicyStore::new();
    store
        .create_policy(make_policy("p1", "users", PolicyType::Read))
        .unwrap();
    assert_eq!(store.policy_count(), 1);

    assert!(store.drop_policy(1, "users", "p1"));
    assert_eq!(store.policy_count(), 0);
}

#[test]
fn tenant_version_bumps_on_create_and_drop_only_when_state_changes() {
    let store = RlsPolicyStore::new();
    assert_eq!(store.tenant_version(1), 0);

    store
        .create_policy(make_policy("p1", "users", PolicyType::Read))
        .unwrap();
    assert_eq!(store.tenant_version(1), 1);

    // Dropping a policy name that does not exist changes nothing.
    assert!(!store.drop_policy(1, "users", "missing"));
    assert_eq!(store.tenant_version(1), 1);

    assert!(store.drop_policy(1, "users", "p1"));
    assert_eq!(store.tenant_version(1), 2);

    // A different tenant's version is untouched.
    assert_eq!(store.tenant_version(2), 0);
}

#[test]
fn all_policy_type_applies_to_both() {
    let store = RlsPolicyStore::new();
    store
        .create_policy(make_policy("both", "data", PolicyType::All))
        .unwrap();

    assert_eq!(store.read_policies(1, "data").len(), 1);
    assert_eq!(store.write_policies(1, "data").len(), 1);
}

#[test]
fn all_policies_for_database_isolates_databases() {
    let store = RlsPolicyStore::new();
    let db1 = nodedb_types::DatabaseId::DEFAULT;
    let db2 = nodedb_types::DatabaseId::new(2);
    let c1 = nodedb_types::QualifiedCollection::new(db1, "users");
    let c2 = nodedb_types::QualifiedCollection::new(db2, "users");
    let c1 = c1.as_str();
    let c2 = c2.as_str();
    store
        .create_policy(make_policy("p_default", c1, PolicyType::Read))
        .unwrap();
    store
        .create_policy(make_policy("p_other", c2, PolicyType::Read))
        .unwrap();

    let default_policies = store.all_policies_for_database(1, db1);
    assert_eq!(default_policies.len(), 1);
    assert_eq!(default_policies[0].name, "p_default");

    let other_policies = store.all_policies_for_database(1, db2);
    assert_eq!(other_policies.len(), 1);
    assert_eq!(other_policies[0].name, "p_other");
}
