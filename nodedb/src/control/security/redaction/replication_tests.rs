use super::*;
use crate::control::security::redaction::types::{RedactionMode, RedactionRule};

fn make_policy(name: &str, tenant_id: u64, collection: &str, for_role: &str) -> RedactionPolicy {
    RedactionPolicy {
        name: name.into(),
        tenant_id,
        collection: collection.into(),
        display_collection: collection.into(),
        for_role: for_role.into(),
        rules: vec![],
    }
}

#[test]
fn install_replicated_policy_replaces_existing() {
    let store = RedactionStore::new();
    store.install_replicated_policy(make_policy("v1", 1, "users", "support"));
    store.install_replicated_policy(RedactionPolicy {
        rules: vec![RedactionRule {
            field: "email".into(),
            mode: RedactionMode::Null,
        }],
        ..make_policy("v2", 1, "users", "support")
    });

    assert_eq!(store.policy_count(), 1);
    let policies = store.list_all_flat();
    assert_eq!(policies.len(), 1);
    assert_eq!(policies[0].name, "v2");
    assert_eq!(policies[0].rules.len(), 1);
}

#[test]
fn policy_exists_and_drop_round_trip() {
    let store = RedactionStore::new();
    assert!(!store.policy_exists(1, "users", "support"));

    store.install_replicated_policy(make_policy("p1", 1, "users", "support"));
    assert!(store.policy_exists(1, "users", "support"));
    // Different tenant, same collection+role — must not exist.
    assert!(!store.policy_exists(2, "users", "support"));

    assert!(store.install_replicated_drop_policy(1, "users", "support"));
    assert!(!store.policy_exists(1, "users", "support"));
    // Dropping again returns false.
    assert!(!store.install_replicated_drop_policy(1, "users", "support"));
}
