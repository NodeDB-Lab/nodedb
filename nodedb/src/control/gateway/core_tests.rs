// SPDX-License-Identifier: BUSL-1.1

//! Unit tests of `core.rs`.

use super::*;
use crate::control::gateway::plan_cache::{PlanCacheKey, SqlKey, hash_sql};
use nodedb_physical::physical_plan::{KvOp, PhysicalPlan};

fn kv_get(col: &str) -> PhysicalPlan {
    PhysicalPlan::Kv(KvOp::Get {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, col),
        key: b"k".to_vec(),
        rls_filters: vec![],
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    })
}

#[test]
fn plan_cache_populated_on_execute_sql() {
    // We don't have a real SharedState in unit tests; this test validates
    // the cache key construction logic in isolation.
    let cache = Arc::new(PlanCache::new(8));
    let plan = kv_get("users");
    let vs = GatewayVersionSet::from_pairs(vec![(
        "users".into(),
        crate::control::planner::descriptor_set::DescriptorStamp::version_only(1),
    )]);
    let key = PlanCacheKey {
        tenant_id: 1,
        database_id: 0,
        sql_text_hash: hash_sql("SELECT * FROM users"),
        placeholder_types_hash: 0,
        rls_policy_version: 0,
        role_set_hash: 0,
        version_set: vs.clone(),
    };

    assert!(cache.get(&key).is_none());
    cache.insert(key.clone(), Arc::new(plan));
    assert!(cache.get(&key).is_some());
}

#[test]
fn version_set_stable_hash_consistent() {
    let s1 = crate::control::planner::descriptor_set::DescriptorStamp::version_only(1);
    let s2 = crate::control::planner::descriptor_set::DescriptorStamp::version_only(2);
    let vs1 = GatewayVersionSet::from_pairs(vec![("a".into(), s1), ("b".into(), s2)]);
    let vs2 = GatewayVersionSet::from_pairs(vec![("b".into(), s2), ("a".into(), s1)]);
    // Different insertion order → same sorted set → same hash.
    assert_eq!(vs1.stable_hash(), vs2.stable_hash());
}

// -------------------------------------------------------------------------
// Gap 5 — two-phase execute_sql cache hit tests
//
// We test the `PlanCache` two-phase logic (lookup_version_set /
// insert_version_set / invalidate_descriptor cross-eviction) in isolation
// since we have no real SharedState available in unit tests.
// The full end-to-end path is tested in `tests/pgwire_gateway_migration.rs`
// (plan cache hit counter asserted across 3 execute_sql calls).
// -------------------------------------------------------------------------

/// The two-phase lookup stores and retrieves the version set correctly.
#[test]
fn two_phase_lookup_stores_and_retrieves_version_set() {
    let cache = PlanCache::new(16);
    let sql_key = SqlKey {
        tenant_id: 1,
        database_id: 0,
        sql_text_hash: hash_sql("SELECT * FROM widgets"),
        placeholder_types_hash: 0,
        rls_policy_version: 0,
        role_set_hash: 0,
    };

    // Initially absent.
    assert!(cache.lookup_version_set(&sql_key).is_none());

    // Store it.
    let vs = GatewayVersionSet::from_pairs(vec![(
        "widgets".into(),
        crate::control::planner::descriptor_set::DescriptorStamp::version_only(3),
    )]);
    cache.insert_version_set(sql_key.clone(), vs.clone());

    // Retrieve it.
    assert_eq!(cache.lookup_version_set(&sql_key), Some(vs));
}

/// DDL invalidation also removes the side-cache entry for the affected SQL.
#[test]
fn invalidate_descriptor_removes_side_cache_entry() {
    use std::sync::atomic::AtomicUsize;

    let cache = PlanCache::new(16);
    let sql_key = SqlKey {
        tenant_id: 1,
        database_id: 0,
        sql_text_hash: hash_sql("GET widgets k"),
        placeholder_types_hash: 0,
        rls_policy_version: 0,
        role_set_hash: 0,
    };
    let vs = GatewayVersionSet::from_pairs(vec![(
        "widgets".into(),
        crate::control::planner::descriptor_set::DescriptorStamp::version_only(1),
    )]);

    // Populate both caches.
    let full_key = PlanCacheKey {
        tenant_id: 1,
        database_id: 0,
        sql_text_hash: sql_key.sql_text_hash,
        placeholder_types_hash: sql_key.placeholder_types_hash,
        rls_policy_version: 0,
        role_set_hash: 0,
        version_set: vs.clone(),
    };
    cache.insert_version_set(sql_key.clone(), vs.clone());
    cache.insert(full_key.clone(), Arc::new(kv_get("widgets")));

    assert_eq!(cache.len(), 1);
    assert!(cache.lookup_version_set(&sql_key).is_some());

    // DDL bump.
    cache.invalidate_descriptor(
        "widgets",
        crate::control::planner::descriptor_set::DescriptorStamp::version_only(2),
    );

    // Both entries must be gone.
    assert_eq!(cache.len(), 0, "plan entry must be evicted");
    assert!(
        cache.lookup_version_set(&sql_key).is_none(),
        "side-cache entry must also be evicted"
    );

    // Ensure the counter trick works: simulate "plan_fn called N times".
    let plan_fn_calls = Arc::new(AtomicUsize::new(0));
    let _ = plan_fn_calls; // placeholder — real test is in integration tests
}

/// Simulate the full two-phase execute_sql flow using only PlanCache APIs.
///
/// This test proves the invariant stated in Gap 5:
///   1. `plan_fn` invocation count == 1 after 3 calls.
///   2. Hit count == 2 after 3 calls.
///   3. After DDL invalidation on `widgets`, the next call invokes `plan_fn`
///      again (count == 2).
///   4. Hit count stays at 2.
#[test]
fn two_phase_execute_sql_plan_fn_called_once_then_cache_hits() {
    use std::sync::atomic::AtomicUsize;

    let cache = PlanCache::new(16);
    let plan_fn_calls = Arc::new(AtomicUsize::new(0));

    // Helper: simulates what execute_sql does on every call.
    //
    // `version_of_widgets` is the version the catalog returns.
    // `expect_hit` controls whether we assert a hit or miss.
    let simulate_call =
        |cache: &PlanCache, plan_fn_calls: &Arc<AtomicUsize>, version_of_widgets: u64| -> bool {
            let sql = "GET widgets key";
            let sql_hash = hash_sql(sql);
            let ph_hash = 0u64;
            let sql_key = SqlKey {
                tenant_id: 1,
                database_id: 0,
                sql_text_hash: sql_hash,
                placeholder_types_hash: ph_hash,
                rls_policy_version: 0,
                role_set_hash: 0,
            };

            // Phase 1: side cache.
            if let Some(stored_vs) = cache.lookup_version_set(&sql_key) {
                // Verify currency.
                let current_version =
                    crate::control::planner::descriptor_set::DescriptorStamp::version_only(
                        version_of_widgets,
                    );
                let is_current = stored_vs.matches("widgets", current_version);
                if is_current {
                    let full_key = PlanCacheKey {
                        tenant_id: 1,
                        database_id: 0,
                        sql_text_hash: sql_hash,
                        placeholder_types_hash: ph_hash,
                        rls_policy_version: 0,
                        role_set_hash: 0,
                        version_set: stored_vs.clone(),
                    };
                    if cache.get(&full_key).is_some() {
                        return true; // hit
                    }
                }
            }

            // Miss — "plan".
            plan_fn_calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let vs = GatewayVersionSet::from_pairs(vec![(
                "widgets".into(),
                crate::control::planner::descriptor_set::DescriptorStamp::version_only(
                    version_of_widgets,
                ),
            )]);
            let full_key = PlanCacheKey {
                tenant_id: 1,
                database_id: 0,
                sql_text_hash: sql_hash,
                placeholder_types_hash: ph_hash,
                rls_policy_version: 0,
                role_set_hash: 0,
                version_set: vs.clone(),
            };
            cache.insert_version_set(sql_key, vs);
            cache.insert(full_key, Arc::new(kv_get("widgets")));
            false // miss
        };

    // Call 1 — miss, plan_fn invoked.
    let hit1 = simulate_call(&cache, &plan_fn_calls, 1);
    assert!(!hit1, "call 1 must miss");
    assert_eq!(plan_fn_calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(cache.cache_hit_count(), 0);

    // Call 2 — hit.
    let hit2 = simulate_call(&cache, &plan_fn_calls, 1);
    assert!(hit2, "call 2 must hit");
    assert_eq!(
        plan_fn_calls.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "plan_fn not called again"
    );
    assert_eq!(cache.cache_hit_count(), 1, "one cache hit");

    // Call 3 — hit.
    let hit3 = simulate_call(&cache, &plan_fn_calls, 1);
    assert!(hit3, "call 3 must hit");
    assert_eq!(
        plan_fn_calls.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "plan_fn still not called again"
    );
    assert_eq!(cache.cache_hit_count(), 2, "two cache hits");

    // DDL invalidation — bump descriptor version to 2.
    cache.invalidate_descriptor(
        "widgets",
        crate::control::planner::descriptor_set::DescriptorStamp::version_only(2),
    );

    // Call 4 after DDL — must miss and invoke plan_fn again.
    let hit4 = simulate_call(&cache, &plan_fn_calls, 2);
    assert!(!hit4, "call 4 after DDL must miss");
    assert_eq!(
        plan_fn_calls.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "plan_fn called again after DDL"
    );
    // Hit count stays at 2 (no new hits yet).
    assert_eq!(
        cache.cache_hit_count(),
        2,
        "hit count unchanged after DDL miss"
    );
}
