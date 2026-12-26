use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::gateway::plan_cache::{PlanCache, PlanCacheKey, hash_sql};
use crate::control::gateway::version_set::GatewayVersionSet;
use crate::control::gateway::{Gateway, PlanCacheInvalidator};
use crate::control::security::catalog::StoredCollection;
use crate::wal::WalManager;

/// Build a minimal SharedState with a gateway plan cache + invalidator installed.
///
/// The SharedState owns the plan cache via `gateway`, and `gateway_invalidator`
/// points to a weak-ref invalidator backed by the same cache. This mirrors
/// the production wiring in `main.rs`.
///
/// Returns state, plan cache, and the backing `TempDir` guard — the caller
/// must keep the guard alive for as long as `shared` is in use.
fn make_test_state() -> (Arc<SharedState>, Arc<PlanCache>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tmpdir");
    let wal_path = dir.path().join("test.wal");

    let wal = Arc::new(WalManager::open_for_testing(&wal_path).expect("wal"));
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let shared = SharedState::new(dispatcher, wal).unwrap();

    // Wire a real Gateway + PlanCacheInvalidator (mirrors main.rs).
    //
    // We use Arc::get_mut — valid here because SharedState::new returns a
    // fresh Arc with refcount=1 and we have not cloned it yet. The clone for
    // Gateway::new is made before the get_mut call; that makes the refcount 2,
    // so we need the raw-pointer write path instead.
    let shared_for_gw = Arc::clone(&shared);
    let gateway = Arc::new(Gateway::new(shared_for_gw));
    let plan_cache = Arc::clone(&gateway.plan_cache);
    let invalidator = Arc::new(PlanCacheInvalidator::new(&gateway.plan_cache));
    // SAFETY: `make_test_state` is single-threaded setup; no concurrent reads
    // of `gateway` / `gateway_invalidator` exist at this point. Fields start
    // as `None` and are written exactly once here.
    unsafe {
        let state = Arc::as_ptr(&shared) as *mut SharedState;
        let _ = (*state).gateway.set(gateway);
        let _ = (*state).gateway_invalidator.set(invalidator);
    }

    (shared, plan_cache, dir)
}

/// Insert a sentinel plan entry for collection `col` at version 1.
fn plant_sentinel(cache: &PlanCache, col: &str) -> PlanCacheKey {
    use nodedb_physical::physical_plan::{KvOp, PhysicalPlan};
    let key = PlanCacheKey {
        tenant_id: 1,
        database_id: 0,
        sql_text_hash: hash_sql(&format!("SELECT * FROM {col}")),
        placeholder_types_hash: 0,
        rls_policy_version: 0,
        role_set_hash: 0,
        version_set: GatewayVersionSet::from_pairs(vec![(
            col.into(),
            crate::control::planner::descriptor_set::DescriptorStamp::version_only(1),
        )]),
    };
    let plan = Arc::new(PhysicalPlan::Kv(KvOp::Get {
        collection: nodedb_types::QualifiedCollection::new(nodedb_types::DatabaseId::DEFAULT, col),
        key: vec![],
        rls_filters: vec![],
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    }));
    cache.insert(key.clone(), plan);
    key
}

// ─────────────────────────────────────────────────────────────────────────────
// PutCollection — must evict entries for the changed collection
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn put_collection_evicts_stale_plan_entries() {
    let (shared, cache, _dir) = make_test_state();
    let key = plant_sentinel(&cache, "orders");
    assert_eq!(cache.len(), 1);

    // PutCollection with a bumped descriptor_version.
    let mut col = StoredCollection::new(1, "orders", "alice");
    col.descriptor_version = 2;
    let entry = CatalogEntry::PutCollection(Box::new(col));

    invalidate_gateway_cache_for_entry(&entry, &shared);

    // Sentinel entry at version=1 must be evicted.
    assert_eq!(cache.len(), 0, "put_collection must evict stale entries");
    assert!(cache.get(&key).is_none());
}

// ─────────────────────────────────────────────────────────────────────────────
// DeactivateCollection — treats collection as gone (version 0)
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn deactivate_collection_evicts_plan_entries() {
    let (shared, cache, _dir) = make_test_state();
    let key = plant_sentinel(&cache, "products");
    assert_eq!(cache.len(), 1);

    let entry = CatalogEntry::DeactivateCollection {
        database_id: 0,
        tenant_id: 1,
        name: "products".into(),
        descriptor_version: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    };

    invalidate_gateway_cache_for_entry(&entry, &shared);

    assert_eq!(cache.len(), 0, "deactivate_collection must evict entries");
    assert!(cache.get(&key).is_none());
}

// ─────────────────────────────────────────────────────────────────────────────
// All other variants — must be no-ops (cache unchanged)
// ─────────────────────────────────────────────────────────────────────────────
//
// We test each Delete* variant directly (simple { tenant_id, name } shape) and
// rely on the compiler's exhaustiveness check for the corresponding Put* arm.
// The Put* variants for complex nested types (StoredTrigger, StoredFunction,
// etc.) are covered by the same `// no-op` arm; constructing them
// requires pages of boilerplate without adding behavioral coverage.

fn assert_noop(
    shared: &Arc<SharedState>,
    cache: &Arc<PlanCache>,
    entry: CatalogEntry,
    label: &str,
) {
    // Plant a sentinel for "sentinel_col" and assert it survives.
    let key = plant_sentinel(cache, "sentinel_col");
    let size_before = cache.len();

    invalidate_gateway_cache_for_entry(&entry, shared);

    assert_eq!(cache.len(), size_before, "{label}: cache must not change");
    assert!(
        cache.get(&key).is_some(),
        "{label}: sentinel entry must survive"
    );
    // Remove sentinel to keep cache clean for next assertion.
    cache.invalidate_descriptor(
        "sentinel_col",
        crate::control::planner::descriptor_set::DescriptorStamp::version_only(0),
    );
}

#[tokio::test]
async fn no_op_variants_do_not_evict_plan_cache() {
    use crate::control::security::catalog::sequence_types::StoredSequence;

    let (shared, cache, _dir) = make_test_state();

    // DeleteSequence
    assert_noop(
        &shared,
        &cache,
        CatalogEntry::DeleteSequence {
            database_id: 0,
            tenant_id: 1,
            name: "seq".into(),
            target_descriptor_version: 0,
            target_hlc: nodedb_types::Hlc::ZERO,
        },
        "DeleteSequence",
    );

    // PutSequence (using StoredSequence::new for minimal construction)
    assert_noop(
        &shared,
        &cache,
        CatalogEntry::PutSequence(Box::new(StoredSequence::new(
            0,
            1,
            "seq2".into(),
            "alice".into(),
        ))),
        "PutSequence",
    );

    // PutSequenceState is tested via the sequence state type which has simple fields.
    // We skip direct construction here (requires epoch + period_key) — the compiler
    // guarantees the arm exists via exhaustiveness.

    // DeleteTrigger
    assert_noop(
        &shared,
        &cache,
        CatalogEntry::DeleteTrigger {
            database_id: crate::types::DatabaseId::DEFAULT,
            tenant_id: 1,
            name: "trig".into(),
            target_descriptor_version: 0,
            target_hlc: nodedb_types::Hlc::ZERO,
        },
        "DeleteTrigger",
    );

    // DeleteFunction
    assert_noop(
        &shared,
        &cache,
        CatalogEntry::DeleteFunction {
            database_id: crate::types::DatabaseId::DEFAULT,
            tenant_id: 1,
            name: "fn_".into(),
            target_descriptor_version: 0,
            target_hlc: nodedb_types::Hlc::ZERO,
        },
        "DeleteFunction",
    );

    // DeleteProcedure
    assert_noop(
        &shared,
        &cache,
        CatalogEntry::DeleteProcedure {
            database_id: crate::types::DatabaseId::DEFAULT,
            tenant_id: 1,
            name: "proc".into(),
            target_descriptor_version: 0,
            target_hlc: nodedb_types::Hlc::ZERO,
        },
        "DeleteProcedure",
    );

    // DeleteSchedule
    assert_noop(
        &shared,
        &cache,
        CatalogEntry::DeleteSchedule {
            database_id: crate::types::DatabaseId::DEFAULT,
            tenant_id: 1,
            name: "sched".into(),
        },
        "DeleteSchedule",
    );

    // DeleteChangeStream
    assert_noop(
        &shared,
        &cache,
        CatalogEntry::DeleteChangeStream {
            database_id: crate::types::DatabaseId::DEFAULT.as_u64(),
            tenant_id: 1,
            name: "stream".into(),
            target_hlc: nodedb_types::Hlc::ZERO,
        },
        "DeleteChangeStream",
    );

    // DropUser
    assert_noop(
        &shared,
        &cache,
        CatalogEntry::DropUser {
            username: "bob".into(),
        },
        "DropUser",
    );

    // DeleteRole
    assert_noop(
        &shared,
        &cache,
        CatalogEntry::DeleteRole {
            name: "analyst".into(),
        },
        "DeleteRole",
    );

    // RevokeApiKey
    assert_noop(
        &shared,
        &cache,
        CatalogEntry::RevokeApiKey {
            key_id: "key_abc".into(),
        },
        "RevokeApiKey",
    );

    // DeleteMaterializedView
    assert_noop(
        &shared,
        &cache,
        CatalogEntry::DeleteMaterializedView {
            database_id: 2,
            tenant_id: 1,
            name: "mv_orders".into(),
            target_descriptor_version: 0,
            target_hlc: nodedb_types::Hlc::ZERO,
        },
        "DeleteMaterializedView",
    );

    // DeleteTenant
    assert_noop(
        &shared,
        &cache,
        CatalogEntry::DeleteTenant { tenant_id: 42 },
        "DeleteTenant",
    );

    // DeleteRlsPolicy
    assert_noop(
        &shared,
        &cache,
        CatalogEntry::DeleteRlsPolicy {
            tenant_id: 1,
            collection: "orders".into(),
            name: "tenant_isolation".into(),
        },
        "DeleteRlsPolicy",
    );

    // DeletePermission
    assert_noop(
        &shared,
        &cache,
        CatalogEntry::DeletePermission {
            target: "collection:1:orders".into(),
            grantee: "user:bob".into(),
            permission: "read".into(),
        },
        "DeletePermission",
    );

    // DeleteScopeGrant
    assert_noop(
        &shared,
        &cache,
        CatalogEntry::DeleteScopeGrant {
            scope_name: "pro:all".into(),
            grantee_type: "org".into(),
            grantee_id: "acme".into(),
        },
        "DeleteScopeGrant",
    );

    // DeleteOwner
    assert_noop(
        &shared,
        &cache,
        CatalogEntry::DeleteOwner {
            object_type: "collection".into(),
            database_id: 0,
            tenant_id: 1,
            object_name: "orders".into(),
        },
        "DeleteOwner",
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// Retention policy — `auto_tier` rewrites the scan, so plans go stale
// ─────────────────────────────────────────────────────────────────────────────

fn retention_policy(
    collection: &str,
) -> crate::engine::timeseries::retention_policy::RetentionPolicyDef {
    crate::engine::timeseries::retention_policy::RetentionPolicyDef {
        database_id: 0,
        tenant_id: 1,
        name: "ret_pol".into(),
        collection: collection.into(),
        tiers: Vec::new(),
        auto_tier: true,
        enabled: true,
        eval_interval_ms: 3_600_000,
        owner: "alice".into(),
        created_at: 0,
    }
}

#[tokio::test]
async fn put_retention_policy_evicts_plans_for_its_collection() {
    let (shared, cache, _dir) = make_test_state();
    let key = plant_sentinel(&cache, "metrics");
    let other = plant_sentinel(&cache, "orders");

    invalidate_gateway_cache_for_entry(
        &CatalogEntry::PutRetentionPolicy(Box::new(retention_policy("metrics"))),
        &shared,
    );

    assert!(
        cache.get(&key).is_none(),
        "the policy's collection is evicted"
    );
    assert!(cache.get(&other).is_some(), "unrelated plans survive");
}

#[tokio::test]
async fn delete_retention_policy_evicts_plans_for_its_collection() {
    let (shared, cache, _dir) = make_test_state();
    let key = plant_sentinel(&cache, "metrics");
    let other = plant_sentinel(&cache, "orders");

    invalidate_gateway_cache_for_entry(
        &CatalogEntry::DeleteRetentionPolicy {
            database_id: 0,
            tenant_id: 1,
            name: "ret_pol".into(),
            collection: "metrics".into(),
        },
        &shared,
    );

    assert!(
        cache.get(&key).is_none(),
        "the policy's collection is evicted"
    );
    assert!(cache.get(&other).is_some(), "unrelated plans survive");
}

// ─────────────────────────────────────────────────────────────────────────────
// Verify that when gateway_invalidator is None, the function is a pure no-op
// ─────────────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn no_gateway_invalidator_is_safe_noop() {
    // Build SharedState WITHOUT wiring the gateway_invalidator.
    // The WAL lives under the guard's directory rather than a fixed path, so
    // it is removed with the guard and two concurrent runs cannot collide on
    // the same file.
    let dir = tempfile::tempdir().expect("tmpdir");
    let wal_path = dir.path().join("test.wal");
    let wal = Arc::new(WalManager::open_for_testing(&wal_path).expect("wal"));
    let (dispatcher, _) = Dispatcher::new(1, 64);
    let shared = SharedState::new(dispatcher, wal).unwrap();
    // gateway_invalidator is None by default.

    let entry = CatalogEntry::PutCollection(Box::new(StoredCollection::new(1, "x", "alice")));

    // Must not panic.
    invalidate_gateway_cache_for_entry(&entry, &shared);
}

#[tokio::test]
async fn delete_array_evicts_using_array_version_key() {
    let (shared, cache, _dir) = make_test_state();
    let version_key = crate::control::gateway::version_set::array_version_key(7, 3, "scene");
    let keyed = plant_sentinel(&cache, &version_key);
    let bare = plant_sentinel(&cache, "scene");

    invalidate_gateway_cache_for_entry(
        &CatalogEntry::DeleteArray {
            database_id: 7,
            tenant_id: 3,
            name: "scene".into(),
            target_hlc: nodedb_types::Hlc::ZERO,
            moved_to: None,
        },
        &shared,
    );

    assert!(
        cache.get(&keyed).is_none(),
        "array entry under array_version_key must be evicted"
    );
    assert!(
        cache.get(&bare).is_some(),
        "unrelated bare collection named 'scene' must survive"
    );
}

#[tokio::test]
async fn put_array_evicts_using_array_version_key() {
    use crate::control::array_catalog::ArrayCatalogEntry;
    use crate::types::{DatabaseId, TenantId};

    let (shared, cache, _dir) = make_test_state();
    let version_key = crate::control::gateway::version_set::array_version_key(7, 3, "scene");
    let keyed = plant_sentinel(&cache, &version_key);
    let bare = plant_sentinel(&cache, "scene");

    let stored = ArrayCatalogEntry {
        array_id: nodedb_array::types::ArrayId::in_database(
            TenantId::new(3),
            DatabaseId::new(7),
            "scene",
        ),
        name: "scene".into(),
        schema_msgpack: vec![0x90],
        schema_hash: 7,
        created_at_ms: 0,
        prefix_bits: 8,
        audit_retain_ms: None,
        minimum_audit_retain_ms: None,
        modification_hlc: nodedb_types::Hlc::ZERO,
        incarnation: nodedb_types::Hlc::ZERO,
    };
    invalidate_gateway_cache_for_entry(&CatalogEntry::PutArray(Box::new(stored)), &shared);

    assert!(
        cache.get(&keyed).is_none(),
        "array entry under array_version_key must be evicted"
    );
    assert!(
        cache.get(&bare).is_some(),
        "unrelated bare collection named 'scene' must survive"
    );
}
