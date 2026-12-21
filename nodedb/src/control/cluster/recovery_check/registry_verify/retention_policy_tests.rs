use super::*;
use crate::engine::timeseries::retention_policy::RetentionPolicyDef;

fn policy(database_id: u64, name: &str, enabled: bool) -> RetentionPolicyDef {
    RetentionPolicyDef {
        database_id,
        tenant_id: 1,
        name: name.into(),
        collection: "m".into(),
        tiers: Vec::new(),
        auto_tier: false,
        enabled,
        eval_interval_ms: 1000,
        owner: "o".into(),
        created_at: 0,
    }
}

/// Two databases may each hold a policy of one name that differ.
#[test]
fn one_name_in_two_databases_is_no_divergence() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("catalog");
    let registry = RetentionPolicyRegistry::new();
    for i in 0..16 {
        let name = format!("p{i}");
        for (database_id, enabled) in [(1, true), (2, false)] {
            let def = policy(database_id, &name, enabled);
            catalog.put_retention_policy(&def).expect("put");
            registry.register(def);
        }
    }

    let divergences = verify_retention_policies(&registry, &catalog).expect("verify");

    assert!(divergences.is_empty(), "{divergences:?}");
}
