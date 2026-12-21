use super::*;
use crate::engine::timeseries::retention_policy::types::{RetentionPolicyDef, TierDef};

fn make_policy(eval_ms: u64) -> RetentionPolicyDef {
    RetentionPolicyDef {
        database_id: 0,
        tenant_id: 1,
        name: "test".into(),
        collection: "metrics".into(),
        tiers: vec![TierDef {
            tier_index: 0,
            resolution_ms: 0,
            aggregates: Vec::new(),
            retain_ms: 604_800_000,
            archive: None,
        }],
        auto_tier: false,
        enabled: true,
        eval_interval_ms: eval_ms,
        owner: "admin".into(),
        created_at: 0,
    }
}

#[test]
fn next_sleep_uses_shortest_interval() {
    let reg = RetentionPolicyRegistry::new();
    reg.register(make_policy(3_600_000)); // 1h
    reg.register({
        let mut p = make_policy(1_800_000); // 30m
        p.name = "fast".into();
        p.collection = "fast_metrics".into();
        p
    });
    assert_eq!(next_sleep_ms(&reg), 1_800_000);
}

#[test]
fn next_sleep_defaults_to_1h() {
    let reg = RetentionPolicyRegistry::new();
    assert_eq!(next_sleep_ms(&reg), 3_600_000);
}
