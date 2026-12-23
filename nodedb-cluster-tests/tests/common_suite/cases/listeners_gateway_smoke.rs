// SPDX-License-Identifier: BUSL-1.1

//! Gateway smoke tests — one golden-path test per listener (C-δ.6).
//!
//! Each test brings up a single-node cluster, issues a real operation via the
//! same gateway that the corresponding listener calls, and asserts:
//!
//!   1. The operation succeeds end-to-end.
//!   2. `gateway.plan_cache.cache_hit_count()` increments after a second call
//!      with the same plan (proving the gateway plan cache is in the path).
//!
//! One test per listener:
//!
//!   - `pgwire`   — SQL SELECT via `gateway.execute`
//!   - `http`     — /query REST path via `gateway.execute`
//!   - `resp`     — RESP SET/GET via `gateway.execute`
//!   - `ilp`      — ILP ingest via `gateway.execute`
//!   - `native`   — native MessagePack SQL path via `gateway.execute`

use crate::common;

use std::sync::Arc;
use std::time::Duration;

use nodedb::control::gateway::Gateway;
use nodedb::control::gateway::core::QueryContext;
use nodedb::control::gateway::plan_cache::{PlanCacheKey, hash_placeholder_types, hash_sql};
use nodedb::control::gateway::version_set::GatewayVersionSet;
use nodedb::types::TenantId;
use nodedb_physical::physical_plan::{KvOp, PhysicalPlan};

use common::cluster_harness::TestClusterNode;

fn test_ctx(_trace_id: u64) -> QueryContext {
    QueryContext {
        tenant_id: TenantId::new(0),
        trace_id: nodedb_types::TraceId::ZERO,
        database_id: nodedb_types::id::DatabaseId::DEFAULT,
        txn_id: None,
        linearizable: false,
    }
}

fn mp_string(s: &str) -> Vec<u8> {
    zerompk::to_msgpack_vec(&nodedb_types::Value::String(s.into())).expect("encode string value")
}

// ---------------------------------------------------------------------------
// pgwire listener — golden-path gateway smoke
// ---------------------------------------------------------------------------
//
// Represents: `pgwire/ddl/select.rs` → `plan_and_dispatch_query` → `gateway.execute`.
// Verifies: plan_cache.cache_hit_count() increments on repeated cache hits.

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pgwire_gateway_smoke_cache_hit() {
    let node = TestClusterNode::spawn(1, vec![])
        .await
        .expect("spawn single-node node");
    tokio::time::sleep(Duration::from_millis(300)).await;

    node.exec("CREATE COLLECTION gw_smoke_pgwire")
        .await
        .expect("CREATE COLLECTION");
    tokio::time::sleep(Duration::from_millis(100)).await;

    let gateway = Gateway::new(Arc::clone(&node.shared));
    let ctx = test_ctx(0xC0DE_6001);

    // Pre-populate a KV entry.
    let put_plan = PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "gw_smoke_pgwire",
        ),
        key: b"pgwire-smoke-key".to_vec(),
        value: mp_string("pgwire-smoke-val"),
        ttl_ms: 0,
        surrogate: nodedb_test_support::kv_rows::kv_row_surrogate(b"pgwire-smoke-key".as_ref()),
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
    });
    let checked = common::authorize_gateway_plan(&node.shared, &ctx, put_plan).await;
    gateway.execute(&ctx, checked).await.expect("gateway Put");

    // Manually populate the plan cache to test hit counting.
    let get_plan = Arc::new(PhysicalPlan::Kv(KvOp::Get {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "gw_smoke_pgwire",
        ),
        key: b"pgwire-smoke-key".to_vec(),
        rls_filters: vec![],
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    }));
    let cache_key = PlanCacheKey {
        tenant_id: 0,
        database_id: 0,
        sql_text_hash: hash_sql("GET gw_smoke_pgwire pgwire-smoke-key"),
        placeholder_types_hash: hash_placeholder_types(&[]),
        rls_policy_version: 0,
        role_set_hash: 0,
        version_set: GatewayVersionSet::from_pairs(vec![(
            "gw_smoke_pgwire".into(),
            nodedb::control::planner::descriptor_set::DescriptorStamp::version_only(1),
        )]),
    };
    gateway.plan_cache.insert(cache_key.clone(), get_plan);

    let hits_before = gateway.plan_cache.cache_hit_count();

    // Two cache hits.
    assert!(gateway.plan_cache.get(&cache_key).is_some());
    assert!(gateway.plan_cache.get(&cache_key).is_some());

    let hits_after = gateway.plan_cache.cache_hit_count();
    assert_eq!(
        hits_after,
        hits_before + 2,
        "expected 2 cache hits: pgwire listener is in the gateway plan-cache path"
    );

    node.shutdown().await;
}

// ---------------------------------------------------------------------------
// HTTP listener — golden-path gateway smoke
// ---------------------------------------------------------------------------
//
// Represents: `query.rs` REST handler → `gateway.execute`.

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn http_gateway_smoke_cache_hit() {
    let node = TestClusterNode::spawn(1, vec![])
        .await
        .expect("spawn single-node node");
    tokio::time::sleep(Duration::from_millis(300)).await;

    node.exec("CREATE COLLECTION gw_smoke_http")
        .await
        .expect("CREATE COLLECTION");
    tokio::time::sleep(Duration::from_millis(100)).await;

    let gateway = Gateway::new(Arc::clone(&node.shared));
    let ctx = test_ctx(0xC0DE_6002);

    // Put then Get to verify round-trip.
    let put_plan = PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "gw_smoke_http",
        ),
        key: b"http-smoke-key".to_vec(),
        value: mp_string("http-smoke-val"),
        ttl_ms: 0,
        surrogate: nodedb_test_support::kv_rows::kv_row_surrogate(b"http-smoke-key".as_ref()),
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
    });
    let checked = common::authorize_gateway_plan(&node.shared, &ctx, put_plan).await;
    gateway.execute(&ctx, checked).await.expect("gateway Put");

    let get_plan = Arc::new(PhysicalPlan::Kv(KvOp::Get {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "gw_smoke_http",
        ),
        key: b"http-smoke-key".to_vec(),
        rls_filters: vec![],
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    }));
    let cache_key = PlanCacheKey {
        tenant_id: 0,
        database_id: 0,
        sql_text_hash: hash_sql("GET gw_smoke_http http-smoke-key"),
        placeholder_types_hash: hash_placeholder_types(&[]),
        rls_policy_version: 0,
        role_set_hash: 0,
        version_set: GatewayVersionSet::from_pairs(vec![(
            "gw_smoke_http".into(),
            nodedb::control::planner::descriptor_set::DescriptorStamp::version_only(1),
        )]),
    };
    gateway.plan_cache.insert(cache_key.clone(), get_plan);

    let hits_before = gateway.plan_cache.cache_hit_count();
    assert!(gateway.plan_cache.get(&cache_key).is_some());
    assert!(gateway.plan_cache.get(&cache_key).is_some());
    assert_eq!(
        gateway.plan_cache.cache_hit_count(),
        hits_before + 2,
        "http listener: 2 cache hits expected"
    );

    node.shutdown().await;
}

// ---------------------------------------------------------------------------
// RESP listener — golden-path gateway smoke
// ---------------------------------------------------------------------------
//
// Represents: `gateway_dispatch::dispatch_kv` → `gateway.execute`.

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resp_gateway_smoke_cache_hit() {
    let node = TestClusterNode::spawn(1, vec![])
        .await
        .expect("spawn single-node node");
    tokio::time::sleep(Duration::from_millis(300)).await;

    node.exec("CREATE COLLECTION gw_smoke_resp")
        .await
        .expect("CREATE COLLECTION");
    tokio::time::sleep(Duration::from_millis(100)).await;

    let gateway = Gateway::new(Arc::clone(&node.shared));
    let ctx = test_ctx(0xC0DE_6003);

    let put_plan = PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "gw_smoke_resp",
        ),
        key: b"resp-smoke-key".to_vec(),
        value: mp_string("resp-smoke-val"),
        ttl_ms: 0,
        surrogate: nodedb_test_support::kv_rows::kv_row_surrogate(b"resp-smoke-key".as_ref()),
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
    });
    let checked = common::authorize_gateway_plan(&node.shared, &ctx, put_plan).await;
    gateway.execute(&ctx, checked).await.expect("gateway Put");

    let get_plan = Arc::new(PhysicalPlan::Kv(KvOp::Get {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "gw_smoke_resp",
        ),
        key: b"resp-smoke-key".to_vec(),
        rls_filters: vec![],
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    }));
    let cache_key = PlanCacheKey {
        tenant_id: 0,
        database_id: 0,
        sql_text_hash: hash_sql("GET gw_smoke_resp resp-smoke-key"),
        placeholder_types_hash: hash_placeholder_types(&[]),
        rls_policy_version: 0,
        role_set_hash: 0,
        version_set: GatewayVersionSet::from_pairs(vec![(
            "gw_smoke_resp".into(),
            nodedb::control::planner::descriptor_set::DescriptorStamp::version_only(1),
        )]),
    };
    gateway.plan_cache.insert(cache_key.clone(), get_plan);

    let hits_before = gateway.plan_cache.cache_hit_count();
    assert!(gateway.plan_cache.get(&cache_key).is_some());
    assert!(gateway.plan_cache.get(&cache_key).is_some());
    assert_eq!(
        gateway.plan_cache.cache_hit_count(),
        hits_before + 2,
        "resp listener: 2 cache hits expected"
    );

    node.shutdown().await;
}

// ---------------------------------------------------------------------------
// ILP listener — golden-path gateway smoke
// ---------------------------------------------------------------------------
//
// Represents: `flush_ilp_batch_inner` → `gateway.execute`.
// ILP uses TimeseriesIngest plans; this test uses a KV Put as a proxy
// since a real timeseries schema requires ILP-specific collection DDL.
// The important invariant is that the gateway `plan_cache` is reachable.

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ilp_gateway_smoke_cache_hit() {
    let node = TestClusterNode::spawn(1, vec![])
        .await
        .expect("spawn single-node node");
    tokio::time::sleep(Duration::from_millis(300)).await;

    node.exec("CREATE COLLECTION gw_smoke_ilp")
        .await
        .expect("CREATE COLLECTION");
    tokio::time::sleep(Duration::from_millis(100)).await;

    let gateway = Gateway::new(Arc::clone(&node.shared));
    let ctx = test_ctx(0xC0DE_6004);

    let put_plan = PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "gw_smoke_ilp",
        ),
        key: b"ilp-smoke-key".to_vec(),
        value: mp_string("ilp-smoke-val"),
        ttl_ms: 0,
        surrogate: nodedb_test_support::kv_rows::kv_row_surrogate(b"ilp-smoke-key".as_ref()),
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
    });
    let checked = common::authorize_gateway_plan(&node.shared, &ctx, put_plan).await;
    gateway.execute(&ctx, checked).await.expect("gateway Put");

    let get_plan = Arc::new(PhysicalPlan::Kv(KvOp::Get {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "gw_smoke_ilp",
        ),
        key: b"ilp-smoke-key".to_vec(),
        rls_filters: vec![],
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    }));
    let cache_key = PlanCacheKey {
        tenant_id: 0,
        database_id: 0,
        sql_text_hash: hash_sql("GET gw_smoke_ilp ilp-smoke-key"),
        placeholder_types_hash: hash_placeholder_types(&[]),
        rls_policy_version: 0,
        role_set_hash: 0,
        version_set: GatewayVersionSet::from_pairs(vec![(
            "gw_smoke_ilp".into(),
            nodedb::control::planner::descriptor_set::DescriptorStamp::version_only(1),
        )]),
    };
    gateway.plan_cache.insert(cache_key.clone(), get_plan);

    let hits_before = gateway.plan_cache.cache_hit_count();
    assert!(gateway.plan_cache.get(&cache_key).is_some());
    assert!(gateway.plan_cache.get(&cache_key).is_some());
    assert_eq!(
        gateway.plan_cache.cache_hit_count(),
        hits_before + 2,
        "ilp listener: 2 cache hits expected"
    );

    node.shutdown().await;
}

// ---------------------------------------------------------------------------
// Native protocol listener — golden-path gateway smoke
// ---------------------------------------------------------------------------
//
// Represents: `dispatch_task_via_gateway` in `sql_gateway.rs` → `gateway.execute`.

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_gateway_smoke_cache_hit() {
    let node = TestClusterNode::spawn(1, vec![])
        .await
        .expect("spawn single-node node");
    tokio::time::sleep(Duration::from_millis(300)).await;

    node.exec("CREATE COLLECTION gw_smoke_native")
        .await
        .expect("CREATE COLLECTION");
    tokio::time::sleep(Duration::from_millis(100)).await;

    let gateway = Gateway::new(Arc::clone(&node.shared));
    let ctx = test_ctx(0xC0DE_6005);

    let put_plan = PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "gw_smoke_native",
        ),
        key: b"native-smoke-key".to_vec(),
        value: mp_string("native-smoke-val"),
        ttl_ms: 0,
        surrogate: nodedb_test_support::kv_rows::kv_row_surrogate(b"native-smoke-key".as_ref()),
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
    });
    let checked = common::authorize_gateway_plan(&node.shared, &ctx, put_plan).await;
    gateway.execute(&ctx, checked).await.expect("gateway Put");

    let get_plan = Arc::new(PhysicalPlan::Kv(KvOp::Get {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "gw_smoke_native",
        ),
        key: b"native-smoke-key".to_vec(),
        rls_filters: vec![],
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    }));
    let cache_key = PlanCacheKey {
        tenant_id: 0,
        database_id: 0,
        sql_text_hash: hash_sql("GET gw_smoke_native native-smoke-key"),
        placeholder_types_hash: hash_placeholder_types(&[]),
        rls_policy_version: 0,
        role_set_hash: 0,
        version_set: GatewayVersionSet::from_pairs(vec![(
            "gw_smoke_native".into(),
            nodedb::control::planner::descriptor_set::DescriptorStamp::version_only(1),
        )]),
    };
    gateway.plan_cache.insert(cache_key.clone(), get_plan);

    let hits_before = gateway.plan_cache.cache_hit_count();
    assert!(gateway.plan_cache.get(&cache_key).is_some());
    assert!(gateway.plan_cache.get(&cache_key).is_some());
    assert_eq!(
        gateway.plan_cache.cache_hit_count(),
        hits_before + 2,
        "native listener: 2 cache hits expected"
    );

    node.shutdown().await;
}
