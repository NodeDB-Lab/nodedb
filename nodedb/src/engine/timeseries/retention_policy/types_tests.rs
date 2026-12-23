use super::*;

#[test]
fn raw_tier_detection() {
    let raw = TierDef {
        tier_index: 0,
        resolution_ms: 0,
        aggregates: Vec::new(),
        retain_ms: 604_800_000,
        archive: None,
    };
    assert!(raw.is_raw());

    let downsample = TierDef {
        tier_index: 1,
        resolution_ms: 60_000,
        aggregates: Vec::new(),
        retain_ms: 7_776_000_000,
        archive: None,
    };
    assert!(!downsample.is_raw());
}

#[test]
fn aggregate_name_generation() {
    let def = RetentionPolicyDef {
        database_id: 0,
        tenant_id: 1,
        name: "sensor_policy".into(),
        collection: "sensor_data".into(),
        tiers: vec![
            TierDef {
                tier_index: 0,
                resolution_ms: 0,
                aggregates: Vec::new(),
                retain_ms: 604_800_000,
                archive: None,
            },
            TierDef {
                tier_index: 1,
                resolution_ms: 60_000,
                aggregates: Vec::new(),
                retain_ms: 7_776_000_000,
                archive: None,
            },
        ],
        auto_tier: false,
        enabled: true,
        eval_interval_ms: RetentionPolicyDef::DEFAULT_EVAL_INTERVAL_MS,
        owner: "admin".into(),
        created_at: 0,
    };
    assert_eq!(def.aggregate_name(1), "_policy_sensor_policy_tier1");
    assert!(def.raw_tier().is_some());
    assert_eq!(def.downsample_tiers().len(), 1);
}

/// Only an enabled policy with AUTO_TIER routes reads to its tiers.
#[test]
fn a_disabled_policy_routes_no_tier() {
    let policy = |enabled, auto_tier| RetentionPolicyDef {
        database_id: 0,
        tenant_id: 1,
        name: "p".into(),
        collection: "c".into(),
        tiers: Vec::new(),
        auto_tier,
        enabled,
        eval_interval_ms: RetentionPolicyDef::DEFAULT_EVAL_INTERVAL_MS,
        owner: "admin".into(),
        created_at: 0,
    };
    assert!(policy(true, true).routes_tiers());
    assert!(!policy(false, true).routes_tiers());
    assert!(!policy(true, false).routes_tiers());
}
