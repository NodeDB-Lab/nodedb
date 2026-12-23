// SPDX-License-Identifier: BUSL-1.1

//! Unit tests for `Gateway` [`PlanCache`].

use std::sync::Arc;

use super::*;
use crate::control::gateway::version_set::GatewayVersionSet;
use nodedb_physical::physical_plan::{KvOp, PhysicalPlan};

fn kv_plan(collection: &str) -> Arc<PhysicalPlan> {
    Arc::new(PhysicalPlan::Kv(KvOp::Get {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            collection,
        ),
        key: vec![],
        rls_filters: vec![],
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    }))
}

fn key(sql: &str, collection: &str, version: u64) -> PlanCacheKey {
    PlanCacheKey {
        tenant_id: 1,
        database_id: 0,
        sql_text_hash: hash_sql(sql),
        placeholder_types_hash: 0,
        rls_policy_version: 0,
        role_set_hash: 0,
        version_set: GatewayVersionSet::from_pairs(vec![(
            collection.into(),
            crate::control::planner::descriptor_set::DescriptorStamp::version_only(version),
        )]),
    }
}

#[test]
fn cache_hit_and_miss() {
    let cache = PlanCache::new(16);
    let k = key("SELECT 1", "users", 1);
    let plan = kv_plan("users");

    assert!(cache.get(&k).is_none());
    cache.insert(k.clone(), Arc::clone(&plan));
    assert!(cache.get(&k).is_some());
}

#[test]
fn version_bump_invalidates_entry() {
    let cache = PlanCache::new(16);
    let k = key("SELECT 1", "users", 1);
    cache.insert(k.clone(), kv_plan("users"));
    assert_eq!(cache.len(), 1);

    // New version bumped — entry at version=1 should be evicted.
    cache.invalidate_descriptor(
        "users",
        crate::control::planner::descriptor_set::DescriptorStamp::version_only(2),
    );
    assert_eq!(cache.len(), 0);
}

#[test]
fn invalidate_descriptor_keeps_unrelated_entries() {
    let cache = PlanCache::new(16);
    let k_users = key("q1", "users", 1);
    let k_orders = key("q2", "orders", 5);
    cache.insert(k_users, kv_plan("users"));
    cache.insert(k_orders, kv_plan("orders"));
    assert_eq!(cache.len(), 2);

    // Bump `users` — only the `users` entry should be evicted.
    cache.invalidate_descriptor(
        "users",
        crate::control::planner::descriptor_set::DescriptorStamp::version_only(2),
    );
    assert_eq!(cache.len(), 1);
}

#[test]
fn lru_eviction_at_capacity() {
    let cap = 4usize;
    let cache = PlanCache::new(cap);
    for i in 0..=cap {
        let k = key(&format!("q{i}"), &format!("col{i}"), 1);
        cache.insert(k, kv_plan("col"));
    }
    // One entry evicted when capacity exceeded.
    assert_eq!(cache.len(), cap);
}

#[test]
fn current_version_entry_survives_invalidation() {
    let cache = PlanCache::new(16);
    let k = key("q", "users", 3);
    cache.insert(k.clone(), kv_plan("users"));

    // Invalidating with the same version keeps the entry.
    cache.invalidate_descriptor(
        "users",
        crate::control::planner::descriptor_set::DescriptorStamp::version_only(3),
    );
    assert_eq!(cache.len(), 1);
    assert!(cache.get(&k).is_some());
}

#[test]
fn concurrent_access_no_panic() {
    use std::sync::Arc;
    use std::thread;

    let cache = Arc::new(PlanCache::new(256));
    let mut handles = Vec::new();

    for i in 0..8u64 {
        let c = Arc::clone(&cache);
        handles.push(thread::spawn(move || {
            let k = PlanCacheKey {
                tenant_id: 1,
                database_id: 0,
                sql_text_hash: i,
                placeholder_types_hash: 0,
                rls_policy_version: 0,
                role_set_hash: 0,
                version_set: GatewayVersionSet::from_pairs(vec![(
                    format!("col{i}"),
                    crate::control::planner::descriptor_set::DescriptorStamp::version_only(i),
                )]),
            };
            c.insert(k.clone(), kv_plan("col"));
            let _ = c.get(&k);
            c.invalidate_descriptor(
                &format!("col{i}"),
                crate::control::planner::descriptor_set::DescriptorStamp::version_only(i + 1),
            );
        }));
    }
    for h in handles {
        h.join().expect("thread panicked");
    }
}

#[test]
fn plan_cache_and_version_set_are_isolated_by_tenant_and_database() {
    let cache = PlanCache::new(16);
    let sql_hash = hash_sql("SELECT * FROM items");
    let vs_t1 = GatewayVersionSet::from_pairs(vec![(
        "items".into(),
        crate::control::planner::descriptor_set::DescriptorStamp::version_only(1),
    )]);

    let sql_key_t1 = SqlKey {
        tenant_id: 1,
        database_id: 0,
        sql_text_hash: sql_hash,
        placeholder_types_hash: 0,
        rls_policy_version: 0,
        role_set_hash: 0,
    };
    let key_t1 = PlanCacheKey {
        tenant_id: 1,
        database_id: 0,
        sql_text_hash: sql_hash,
        placeholder_types_hash: 0,
        rls_policy_version: 0,
        role_set_hash: 0,
        version_set: vs_t1.clone(),
    };
    cache.insert_version_set(sql_key_t1.clone(), vs_t1.clone());
    cache.insert(key_t1.clone(), kv_plan("items"));

    let sql_key_t2 = SqlKey {
        tenant_id: 2,
        database_id: 0,
        sql_text_hash: sql_hash,
        placeholder_types_hash: 0,
        rls_policy_version: 0,
        role_set_hash: 0,
    };
    let key_t2 = PlanCacheKey {
        tenant_id: 2,
        database_id: 0,
        sql_text_hash: sql_hash,
        placeholder_types_hash: 0,
        rls_policy_version: 0,
        role_set_hash: 0,
        version_set: vs_t1.clone(),
    };
    assert!(cache.lookup_version_set(&sql_key_t2).is_none());
    assert!(cache.get(&key_t2).is_none());

    let sql_key_db2 = SqlKey {
        tenant_id: 1,
        database_id: 7,
        sql_text_hash: sql_hash,
        placeholder_types_hash: 0,
        rls_policy_version: 0,
        role_set_hash: 0,
    };
    let key_db2 = PlanCacheKey {
        tenant_id: 1,
        database_id: 7,
        sql_text_hash: sql_hash,
        placeholder_types_hash: 0,
        rls_policy_version: 0,
        role_set_hash: 0,
        version_set: vs_t1,
    };
    assert!(cache.lookup_version_set(&sql_key_db2).is_none());
    assert!(cache.get(&key_db2).is_none());
    assert!(cache.lookup_version_set(&sql_key_t1).is_some());
    assert!(cache.get(&key_t1).is_some());
}

#[test]
fn zero_capacity_never_caches_plans_or_version_sets() {
    let cache = PlanCache::new(0);
    let sql_key = SqlKey {
        tenant_id: 1,
        database_id: 0,
        sql_text_hash: hash_sql("SELECT * FROM users"),
        placeholder_types_hash: 0,
        rls_policy_version: 0,
        role_set_hash: 0,
    };
    let vs = GatewayVersionSet::from_pairs(vec![(
        "users".into(),
        crate::control::planner::descriptor_set::DescriptorStamp::version_only(1),
    )]);
    let full_key = PlanCacheKey {
        tenant_id: 1,
        database_id: 0,
        sql_text_hash: sql_key.sql_text_hash,
        placeholder_types_hash: 0,
        rls_policy_version: 0,
        role_set_hash: 0,
        version_set: vs.clone(),
    };

    cache.insert_version_set(sql_key.clone(), vs);
    cache.insert(full_key.clone(), kv_plan("users"));

    assert_eq!(cache.len(), 0);
    assert!(cache.is_empty());
    assert!(cache.lookup_version_set(&sql_key).is_none());
    assert!(cache.get(&full_key).is_none());
    let inner = cache.inner.lock().unwrap();
    assert_eq!(inner.version_set_index.len(), 0);
    assert_eq!(inner.version_set_order.len(), 0);
}

#[test]
fn eviction_synchronizes_version_set_index_and_preserves_hot_keys() {
    let cache = PlanCache::new(2);

    let make_pair = |sql: &str, col: &str| {
        let sql_hash = hash_sql(sql);
        let vs = GatewayVersionSet::from_pairs(vec![(
            col.into(),
            crate::control::planner::descriptor_set::DescriptorStamp::version_only(1),
        )]);
        let sql_key = SqlKey {
            tenant_id: 1,
            database_id: 0,
            sql_text_hash: sql_hash,
            placeholder_types_hash: 0,
            rls_policy_version: 0,
            role_set_hash: 0,
        };
        let full_key = PlanCacheKey {
            tenant_id: 1,
            database_id: 0,
            sql_text_hash: sql_hash,
            placeholder_types_hash: 0,
            rls_policy_version: 0,
            role_set_hash: 0,
            version_set: vs.clone(),
        };
        (sql_key, vs, full_key)
    };

    let (sk1, vs1, k1) = make_pair("SELECT 1", "c1");
    let (sk2, vs2, k2) = make_pair("SELECT 2", "c2");
    let (sk3, vs3, k3) = make_pair("SELECT 3", "c3");

    cache.insert_version_set(sk1.clone(), vs1);
    cache.insert(k1.clone(), kv_plan("c1"));
    cache.insert_version_set(sk2.clone(), vs2);
    cache.insert(k2.clone(), kv_plan("c2"));

    // Touch k1 so it becomes the hot (MRU) entry while k2 becomes LRU.
    assert!(cache.get(&k1).is_some());

    // Inserting k3 (mirroring execute_sql order: version_set then plan) must
    // evict k2 and sk2 while keeping hot k1 and sk1 intact.
    cache.insert_version_set(sk3.clone(), vs3);
    cache.insert(k3.clone(), kv_plan("c3"));

    assert_eq!(cache.len(), 2);
    assert!(cache.get(&k1).is_some(), "hot plan k1 must stay cached");
    assert!(
        cache.lookup_version_set(&sk1).is_some(),
        "hot version_set sk1 must stay cached"
    );
    assert!(cache.get(&k2).is_none(), "cold plan k2 must be evicted");
    assert!(
        cache.lookup_version_set(&sk2).is_none(),
        "cold version_set sk2 must be evicted"
    );
    assert!(cache.get(&k3).is_some());
    assert!(cache.lookup_version_set(&sk3).is_some());

    let inner = cache.inner.lock().unwrap();
    assert_eq!(inner.version_set_index.len(), 2);
    assert_eq!(inner.version_set_order.len(), 2);
}

#[test]
fn insert_version_set_prunes_orphans_before_evicting_cached_sql_keys() {
    let cache = PlanCache::new(2);
    let k1 = key("SELECT * FROM live", "live", 1);
    let sk_live = k1.sql_key();
    let sk_orphan_a = SqlKey {
        tenant_id: 1,
        database_id: 0,
        sql_text_hash: hash_sql("ORPHAN A"),
        placeholder_types_hash: 0,
        rls_policy_version: 0,
        role_set_hash: 0,
    };
    let sk_orphan_b = SqlKey {
        tenant_id: 1,
        database_id: 0,
        sql_text_hash: hash_sql("ORPHAN B"),
        placeholder_types_hash: 0,
        rls_policy_version: 0,
        role_set_hash: 0,
    };

    let vs = GatewayVersionSet::from_pairs(vec![(
        "live".into(),
        crate::control::planner::descriptor_set::DescriptorStamp::version_only(1),
    )]);
    cache.insert_version_set(sk_orphan_a.clone(), vs.clone());
    cache.insert_version_set(sk_live.clone(), vs.clone());
    cache.insert(k1.clone(), kv_plan("live"));

    // Side cache is full (2). Inserting another orphan must evict the
    // older orphan (sk_orphan_a), keeping sk_live backed by k1 intact.
    cache.insert_version_set(sk_orphan_b.clone(), vs);

    assert!(cache.lookup_version_set(&sk_orphan_a).is_none());
    assert!(cache.lookup_version_set(&sk_live).is_some());
    assert!(cache.lookup_version_set(&sk_orphan_b).is_some());
    assert_eq!(cache.inner.lock().unwrap().version_set_index.len(), 2);
}

#[test]
fn plan_cache_isolates_by_rls_policy_version_and_role_set_hash() {
    let cache = PlanCache::new(16);
    let sql_hash = hash_sql("SELECT * FROM emp_workers");
    let vs = GatewayVersionSet::from_pairs(vec![(
        "emp_workers".into(),
        crate::control::planner::descriptor_set::DescriptorStamp::version_only(1),
    )]);

    let roles_a = hash_role_set(&["tenant_reader", "payroll_approver"]);
    let roles_a_reordered = hash_role_set(&["payroll_approver", "tenant_reader"]);
    let roles_b = hash_role_set(&["tenant_reader"]);
    assert_eq!(roles_a, roles_a_reordered);
    assert_ne!(roles_a, roles_b);

    let key_a = PlanCacheKey {
        tenant_id: 1,
        database_id: 2,
        sql_text_hash: sql_hash,
        placeholder_types_hash: 0,
        rls_policy_version: 1,
        role_set_hash: roles_a,
        version_set: vs.clone(),
    };
    cache.insert_version_set(key_a.sql_key(), vs.clone());
    cache.insert(key_a.clone(), kv_plan("emp_workers"));

    // Same roles in different order hit the same entry.
    let key_a_reordered = PlanCacheKey {
        role_set_hash: roles_a_reordered,
        ..key_a.clone()
    };
    assert!(cache.get(&key_a_reordered).is_some());
    assert!(
        cache
            .lookup_version_set(&key_a_reordered.sql_key())
            .is_some()
    );

    // Different role_set_hash must miss both caches.
    let key_diff_roles = PlanCacheKey {
        role_set_hash: roles_b,
        ..key_a.clone()
    };
    assert!(cache.get(&key_diff_roles).is_none());
    assert!(
        cache
            .lookup_version_set(&key_diff_roles.sql_key())
            .is_none()
    );

    // Different rls_policy_version must miss both caches.
    let key_diff_rls = PlanCacheKey {
        rls_policy_version: 2,
        ..key_a
    };
    assert!(cache.get(&key_diff_rls).is_none());
    assert!(cache.lookup_version_set(&key_diff_rls.sql_key()).is_none());

    // Active RLS disables cross-actor reuse because RLS inlines $auth.* literals,
    // while dropping all policies re-enables reuse (isolated by rls_policy_version).
    assert!(can_reuse_plan_cache(false));
    assert!(!can_reuse_plan_cache(true));
}
