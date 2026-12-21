use crate::control::security::catalog::types::SystemCatalog;
use crate::engine::timeseries::retention_policy::types::*;

fn make_catalog() -> SystemCatalog {
    let dir = tempfile::tempdir().unwrap();
    SystemCatalog::open(&dir.path().join("system.redb")).unwrap()
}

#[test]
fn put_and_load() {
    let cat = make_catalog();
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
        created_at: 1000,
    };
    cat.put_retention_policy(&def).unwrap();

    let all = cat.load_all_retention_policies().unwrap();
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].name, "sensor_policy");
    assert_eq!(all[0].collection, "sensor_data");
    assert_eq!(all[0].tiers.len(), 2);
    assert!(all[0].tiers[0].is_raw());
    assert_eq!(all[0].tiers[1].resolution_ms, 60_000);
}

#[test]
fn delete_retention_policy() {
    let cat = make_catalog();
    let def = RetentionPolicyDef {
        database_id: 0,
        tenant_id: 1,
        name: "p1".into(),
        collection: "c1".into(),
        tiers: vec![TierDef {
            tier_index: 0,
            resolution_ms: 0,
            aggregates: Vec::new(),
            retain_ms: 86_400_000,
            archive: None,
        }],
        auto_tier: false,
        enabled: true,
        eval_interval_ms: RetentionPolicyDef::DEFAULT_EVAL_INTERVAL_MS,
        owner: "admin".into(),
        created_at: 0,
    };
    cat.put_retention_policy(&def).unwrap();
    assert!(cat.delete_retention_policy(0, 1, "p1").unwrap());
    assert!(!cat.delete_retention_policy(0, 1, "p1").unwrap());
    assert!(cat.load_all_retention_policies().unwrap().is_empty());
}

#[test]
fn overwrite_policy() {
    let cat = make_catalog();
    let mut def = RetentionPolicyDef {
        database_id: 0,
        tenant_id: 1,
        name: "p1".into(),
        collection: "c1".into(),
        tiers: vec![TierDef {
            tier_index: 0,
            resolution_ms: 0,
            aggregates: Vec::new(),
            retain_ms: 86_400_000,
            archive: None,
        }],
        auto_tier: false,
        enabled: true,
        eval_interval_ms: RetentionPolicyDef::DEFAULT_EVAL_INTERVAL_MS,
        owner: "admin".into(),
        created_at: 0,
    };
    cat.put_retention_policy(&def).unwrap();

    def.enabled = false;
    cat.put_retention_policy(&def).unwrap();

    let all = cat.load_all_retention_policies().unwrap();
    assert_eq!(all.len(), 1);
    assert!(!all[0].enabled);
}
