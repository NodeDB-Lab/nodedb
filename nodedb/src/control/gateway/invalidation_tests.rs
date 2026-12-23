use std::sync::Arc;

use super::*;
use crate::control::gateway::plan_cache::{PlanCache, PlanCacheKey, hash_sql};
use crate::control::gateway::version_set::GatewayVersionSet;
use nodedb_physical::physical_plan::{KvOp, PhysicalPlan};

fn kv_plan() -> Arc<PhysicalPlan> {
    Arc::new(PhysicalPlan::Kv(KvOp::Get {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "users",
        ),
        key: vec![],
        rls_filters: vec![],
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    }))
}

fn key_for(sql: &str, col: &str, version: u64) -> PlanCacheKey {
    PlanCacheKey {
        tenant_id: 1,
        database_id: 0,
        sql_text_hash: hash_sql(sql),
        placeholder_types_hash: 0,
        rls_policy_version: 0,
        role_set_hash: 0,
        version_set: GatewayVersionSet::from_pairs(vec![(
            col.into(),
            crate::control::planner::descriptor_set::DescriptorStamp::version_only(version),
        )]),
    }
}

#[test]
fn invalidate_drops_stale_entries_only() {
    let cache = Arc::new(PlanCache::new(16));
    let invalidator = PlanCacheInvalidator::new(&cache);

    let k_users_v1 = key_for("q1", "users", 1);
    let k_orders_v5 = key_for("q2", "orders", 5);

    cache.insert(k_users_v1.clone(), kv_plan());
    cache.insert(k_orders_v5.clone(), kv_plan());
    assert_eq!(cache.len(), 2);

    invalidator.invalidate(
        "users",
        crate::control::planner::descriptor_set::DescriptorStamp::version_only(2),
    );

    // users entry at version=1 is gone; orders entry is intact.
    assert_eq!(cache.len(), 1);
    assert!(cache.get(&k_users_v1).is_none());
    assert!(cache.get(&k_orders_v5).is_some());
}

#[test]
fn invalidate_noop_when_cache_dropped() {
    let cache = Arc::new(PlanCache::new(4));
    let invalidator = PlanCacheInvalidator::new(&cache);
    drop(cache);
    // Should not panic.
    invalidator.invalidate(
        "any_collection",
        crate::control::planner::descriptor_set::DescriptorStamp::version_only(99),
    );
}
