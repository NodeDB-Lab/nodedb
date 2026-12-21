use super::*;
use crate::control::server::shared::session::conn_scope;
use crate::engine::timeseries::retention_policy::TierDef;

fn sample(name: &str, collection: &str) -> RetentionPolicyDef {
    RetentionPolicyDef {
        database_id: 0,
        tenant_id: 1,
        name: name.to_owned(),
        collection: collection.to_owned(),
        tiers: vec![TierDef {
            tier_index: 0,
            resolution_ms: 0,
            aggregates: Vec::new(),
            retain_ms: 60_000,
            archive: None,
        }],
        auto_tier: false,
        enabled: true,
        eval_interval_ms: RetentionPolicyDef::DEFAULT_EVAL_INTERVAL_MS,
        owner: "alice".into(),
        created_at: 100,
    }
}

#[tokio::test]
async fn create_then_drop_policy_in_one_txn_is_consistent() {
    let reg = RetentionPolicyRegistry::new();
    reg.register(sample("old_p", "metrics"));
    conn_scope::scoped(async {
        ddl_buffer::activate();
        assert!(resolve_retention_policy_for_collection(0, 1, "metrics", &reg).is_some());
        assert!(ddl_buffer::try_buffer(
            CatalogEntry::DeleteRetentionPolicy {
                database_id: 0,
                tenant_id: 1,
                name: "old_p".into(),
                collection: "metrics".into(),
            }
        ));
        assert!(resolve_retention_policy_for_collection(0, 1, "metrics", &reg).is_none());
        assert!(ddl_buffer::try_buffer(CatalogEntry::PutRetentionPolicy(
            Box::new(sample("new_p", "metrics"))
        )));
        let resolved =
            resolve_retention_policy_for_collection(0, 1, "metrics", &reg).expect("new_p");
        assert_eq!(resolved.name, "new_p");
        assert_eq!(resolve_retention_policies(0, 1, &reg).len(), 1);
    })
    .await;
}
