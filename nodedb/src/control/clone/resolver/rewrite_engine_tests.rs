// SPDX-License-Identifier: BUSL-1.1

use std::sync::{Arc, RwLock};

use nodedb_cluster::{NexarTransport, RoutingTable, TransportCredentials};
use nodedb_physical::physical_plan::{DocumentOp, KvOp, PhysicalPlan};
use nodedb_types::{CollectionKey, DatabaseId, QualifiedCollection, SystemTimeScope, TenantId};

use super::{rewrite_document, rewrite_kv};
use crate::bridge::dispatch::Dispatcher;
use crate::control::clone::resolver::refusal::SourceRewrite;
use crate::control::clone::resolver::rewrite::RewriteCtx;
use crate::control::state::SharedState;
use crate::types::VShardId;
use crate::wal::WalManager;

#[test]
fn kv_clone_rewrite_clamps_system_time_and_rejects_all_versions() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("kv-rewrite.wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 4);
    let state = SharedState::new(dispatcher, wal).expect("state");

    let src_db = DatabaseId::new(1);
    let tgt_db = DatabaseId::new(2);
    let ctx = RewriteCtx {
        source_db_id: src_db,
        tenant_id: TenantId::new(1),
        target_coll: "kv_items",
        source_coll: "kv_items",
        target_qualified: QualifiedCollection::new(tgt_db, "kv_items"),
        source_qualified: QualifiedCollection::new(src_db, "kv_items"),
        effective_source_ms: Some(1_000),
        kv_surrogate_ceiling: Some(7),
        state: &state,
    };

    let scan_current = PhysicalPlan::Kv(KvOp::Scan {
        collection: QualifiedCollection::new(tgt_db, "kv_items"),
        cursor: Vec::new(),
        count: 10,
        filters: Vec::new(),
        rls_filters: Vec::new(),
        projection: Vec::new(),
        computed_columns: Vec::new(),
        match_pattern: None,
        sort_keys: Vec::new(),
        surrogate_ceiling: None,
        system_time: SystemTimeScope::Current,
        sync_envelopes: false,
        include_cursor: false,
    });
    let PhysicalPlan::Kv(KvOp::Scan { system_time, .. }) = (match rewrite_kv(
        &scan_current,
        match &scan_current {
            PhysicalPlan::Kv(op) => op,
            _ => unreachable!(),
        },
        &ctx,
    )
    .expect("clamp Current")
    {
        SourceRewrite::Task(plan) => *plan,
        SourceRewrite::NoSourceTask => panic!("expected rewritten Scan task"),
    }) else {
        panic!("expected Kv Scan");
    };
    assert_eq!(system_time, SystemTimeScope::AsOf(1_000));

    let scan_earlier = PhysicalPlan::Kv(KvOp::Scan {
        collection: QualifiedCollection::new(tgt_db, "kv_items"),
        cursor: Vec::new(),
        count: 10,
        filters: Vec::new(),
        rls_filters: Vec::new(),
        projection: Vec::new(),
        computed_columns: Vec::new(),
        match_pattern: None,
        sort_keys: Vec::new(),
        surrogate_ceiling: None,
        system_time: SystemTimeScope::AsOf(500),
        sync_envelopes: false,
        include_cursor: false,
    });
    let PhysicalPlan::Kv(KvOp::Scan { system_time, .. }) = (match rewrite_kv(
        &scan_earlier,
        match &scan_earlier {
            PhysicalPlan::Kv(op) => op,
            _ => unreachable!(),
        },
        &ctx,
    )
    .expect("keep stricter AsOf")
    {
        SourceRewrite::Task(plan) => *plan,
        SourceRewrite::NoSourceTask => panic!("expected rewritten Scan task"),
    }) else {
        panic!("expected Kv Scan");
    };
    assert_eq!(system_time, SystemTimeScope::AsOf(500));

    let scan_all = PhysicalPlan::Kv(KvOp::Scan {
        collection: QualifiedCollection::new(tgt_db, "kv_items"),
        cursor: Vec::new(),
        count: 10,
        filters: Vec::new(),
        rls_filters: Vec::new(),
        projection: Vec::new(),
        computed_columns: Vec::new(),
        match_pattern: None,
        sort_keys: Vec::new(),
        surrogate_ceiling: None,
        system_time: SystemTimeScope::AllVersions,
        sync_envelopes: false,
        include_cursor: false,
    });
    assert!(matches!(
        rewrite_kv(
            &scan_all,
            match &scan_all {
                PhysicalPlan::Kv(op) => op,
                _ => unreachable!(),
            },
            &ctx
        ),
        Err(crate::Error::PlanError { .. })
    ));

    let get_current = PhysicalPlan::Kv(KvOp::Get {
        collection: QualifiedCollection::new(tgt_db, "kv_items"),
        key: b"k1".to_vec(),
        rls_filters: Vec::new(),
        surrogate_ceiling: None,
        system_time: SystemTimeScope::Current,
    });
    let PhysicalPlan::Kv(KvOp::Get { system_time, .. }) = (match rewrite_kv(
        &get_current,
        match &get_current {
            PhysicalPlan::Kv(op) => op,
            _ => unreachable!(),
        },
        &ctx,
    )
    .expect("clamp Get Current")
    {
        SourceRewrite::Task(plan) => *plan,
        SourceRewrite::NoSourceTask => panic!("expected rewritten Get task"),
    }) else {
        panic!("expected Kv Get");
    };
    assert_eq!(system_time, SystemTimeScope::AsOf(1_000));

    let get_all = PhysicalPlan::Kv(KvOp::Get {
        collection: QualifiedCollection::new(tgt_db, "kv_items"),
        key: b"k1".to_vec(),
        rls_filters: Vec::new(),
        surrogate_ceiling: None,
        system_time: SystemTimeScope::AllVersions,
    });
    assert!(matches!(
        rewrite_kv(
            &get_all,
            match &get_all {
                PhysicalPlan::Kv(op) => op,
                _ => unreachable!(),
            },
            &ctx
        ),
        Err(crate::Error::PlanError { .. })
    ));
}

#[tokio::test]
async fn doc_point_get_clone_rewrite_propagates_surrogate_lookup_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("doc-rewrite.wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 4);
    let mut state = SharedState::new(dispatcher, wal).expect("state");
    let mut routing = RoutingTable::uniform(1, &[1], 1);
    routing.clear_leader(1);
    let transport = Arc::new(
        NexarTransport::new(
            1,
            "127.0.0.1:0".parse().expect("addr"),
            TransportCredentials::Insecure,
        )
        .expect("transport"),
    );
    let state_mut = Arc::get_mut(&mut state).expect("sole");
    state_mut.cluster_routing = Some(Arc::new(RwLock::new(routing)));
    state_mut.cluster_transport = Some(transport);

    let src_db = DatabaseId::new(1);
    let tgt_db = DatabaseId::new(2);
    let ctx = RewriteCtx {
        source_db_id: src_db,
        tenant_id: TenantId::new(1),
        target_coll: "items",
        source_coll: "items",
        target_qualified: QualifiedCollection::new(tgt_db, "items"),
        source_qualified: QualifiedCollection::new(src_db, "items"),
        effective_source_ms: None,
        kv_surrogate_ceiling: None,
        state: &state,
    };

    let op = DocumentOp::PointGet {
        collection: QualifiedCollection::new(tgt_db, "items"),
        document_id: "doc-1".into(),
        surrogate: None,
        pk_bytes: b"doc-1".to_vec(),
        rls_filters: Vec::new(),
        system_time: SystemTimeScope::Current,
        valid_at_ms: None,
        include_version: false,
    };
    let plan = PhysicalPlan::Document(op.clone());

    let expected_vshard = VShardId::from_collection(CollectionKey::from_bare(src_db, "items"));
    let err = rewrite_document(&plan, &op, &ctx)
        .await
        .expect_err("lookup error must propagate");
    assert!(
        matches!(err, crate::Error::NoLeader { vshard_id } if vshard_id == expected_vshard),
        "expected NoLeader for {expected_vshard:?}, got {err:?}"
    );
}
