use super::super::types::PolicyType;
use super::*;

fn policy(name: &str, tenant_id: u64) -> RlsPolicy {
    RlsPolicy {
        name: name.into(),
        collection: "users".into(),
        display_collection: "users".into(),
        tenant_id,
        policy_type: PolicyType::Read,
        compiled_predicate: None,
        mode: Default::default(),
        on_deny: Default::default(),
        enabled: true,
        created_by: "admin".into(),
        created_at: 0,
    }
}

/// The Raft-applier path bumps the tenant version exactly like the
/// proposer-side `create_policy` / `drop_policy` do — this is the path
/// production `CREATE`/`DROP RLS POLICY` actually runs through, on
/// every node, so a stale plan cache must go stale here too.
#[test]
fn install_replicated_policy_bumps_tenant_version() {
    let store = RlsPolicyStore::new();
    assert_eq!(store.tenant_version(1), 0);

    store.install_replicated_policy(policy("p1", 1));
    assert_eq!(store.tenant_version(1), 1);

    // Replacing the same policy still bumps — its predicate may differ.
    store.install_replicated_policy(policy("p1", 1));
    assert_eq!(store.tenant_version(1), 2);

    assert!(store.install_replicated_drop_policy(1, "users", "p1"));
    assert_eq!(store.tenant_version(1), 3);

    // Dropping an absent policy changes nothing.
    assert!(!store.install_replicated_drop_policy(1, "users", "p1"));
    assert_eq!(store.tenant_version(1), 3);

    assert_eq!(store.tenant_version(2), 0);
}
