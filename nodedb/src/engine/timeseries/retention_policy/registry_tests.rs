use super::*;
use crate::engine::timeseries::retention_policy::types::TierDef;

fn make_policy(tenant_id: u64, name: &str, collection: &str) -> RetentionPolicyDef {
    RetentionPolicyDef {
        database_id: 0,
        tenant_id,
        name: name.into(),
        collection: collection.into(),
        tiers: vec![TierDef {
            tier_index: 0,
            resolution_ms: 0,
            aggregates: Vec::new(),
            retain_ms: 604_800_000,
            archive: None,
        }],
        auto_tier: false,
        enabled: true,
        eval_interval_ms: RetentionPolicyDef::DEFAULT_EVAL_INTERVAL_MS,
        owner: "admin".into(),
        created_at: 0,
    }
}

#[test]
fn register_and_get() {
    let reg = RetentionPolicyRegistry::new();
    let p = make_policy(1, "p1", "metrics");
    reg.register(p);

    let found = reg.get(0, 1, "p1").unwrap();
    assert_eq!(found.collection, "metrics");
    assert!(reg.get(0, 1, "nonexistent").is_none());
    assert!(reg.get(0, 2, "p1").is_none());
}

#[test]
fn get_for_collection() {
    let reg = RetentionPolicyRegistry::new();
    reg.register(make_policy(1, "p1", "metrics"));
    reg.register(make_policy(1, "p2", "logs"));

    let found = reg.get_for_collection(0, 1, "metrics").unwrap();
    assert_eq!(found.name, "p1");
    assert!(reg.get_for_collection(0, 1, "other").is_none());
}

#[test]
fn unregister() {
    let reg = RetentionPolicyRegistry::new();
    reg.register(make_policy(1, "p1", "metrics"));
    reg.unregister(0, 1, "p1");
    assert!(reg.get(0, 1, "p1").is_none());
}

#[test]
fn list_enabled() {
    let reg = RetentionPolicyRegistry::new();
    reg.register(make_policy(1, "p1", "m1"));
    let mut disabled = make_policy(1, "p2", "m2");
    disabled.enabled = false;
    reg.register(disabled);

    let enabled = reg.list_all_enabled();
    assert_eq!(enabled.len(), 1);
    assert_eq!(enabled[0].name, "p1");
}

#[test]
fn bulk_load() {
    let reg = RetentionPolicyRegistry::new();
    reg.register(make_policy(1, "old", "old_coll"));

    let defs = vec![make_policy(1, "a", "c1"), make_policy(2, "b", "c2")];
    reg.load(defs);

    assert!(reg.get(0, 1, "old").is_none());
    assert!(reg.get(0, 1, "a").is_some());
    assert!(reg.get(0, 2, "b").is_some());
}
