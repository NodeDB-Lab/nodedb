use super::*;
use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan};
use nodedb_types::SystemTimeScope;

use crate::control::server::shared::session::TxnSnapshotCut;

fn scan_task() -> PhysicalTask {
    scan_task_at(SystemTimeScope::Current)
}

fn scan_task_at(system_time: SystemTimeScope) -> PhysicalTask {
    PhysicalTask {
        tenant_id: crate::types::TenantId::new(1),
        database_id: crate::types::DatabaseId::DEFAULT,
        vshard_id: crate::types::VShardId::new(0),
        plan: PhysicalPlan::Document(DocumentOp::Scan {
            collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "docs",
            ),
            limit: usize::MAX,
            offset: 0,
            filters: Vec::new(),
            rls_filters: Vec::new(),
            sort_keys: Vec::new(),
            distinct: false,
            projection: Vec::new(),
            computed_columns: Vec::new(),
            window_functions: Vec::new(),
            system_time,
            valid_at_ms: None,
            prefilter: None,
        }),
        post_set_op: nodedb_physical::physical_task::PostSetOp::None,
        txn_id: None,
    }
}

fn scope_of(task: &PhysicalTask) -> Vec<SystemTimeScope> {
    crate::control::planner::system_cut::plan_scopes(&task.plan)
}

/// A statement that names a cut is refused when no node can pin it, in
/// and out of a block. A context with no gateway has no such node. A
/// metadata task is never dispatched, so it stays allowed.
#[tokio::test]
async fn an_unpinned_cut_with_no_live_node_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = std::sync::Arc::new(
        crate::wal::WalManager::open_for_testing(&dir.path().join("test.wal")).expect("wal"),
    );
    let (dispatcher, _data_sides) = crate::bridge::dispatch::Dispatcher::new(1, 64);
    let state = crate::control::state::SharedState::new(dispatcher, wal).expect("state");
    let ctx = QueryContext::for_state(&state);
    let as_of = SystemTimeScope::AsOf(1_800_000_000_000);

    let mut autocommit = vec![scan_task_at(as_of)];
    let err = ctx
        .pin_statement_cut(
            &mut autocommit,
            PlanningPurpose::Execute,
            PlanCacheEligibility::Cacheable,
        )
        .await
        .expect_err("no node can pin the cut");
    assert!(matches!(err, crate::Error::Internal { .. }), "{err:?}");
    assert_eq!(scope_of(&autocommit[0]), vec![as_of]);

    ctx.set_txn_snapshot(Some(TxnSnapshotCut {
        ordinal: 42,
        cut_marker: 0,
    }));
    let mut in_block = vec![scan_task_at(as_of)];
    let err = ctx
        .pin_statement_cut(
            &mut in_block,
            PlanningPurpose::Execute,
            PlanCacheEligibility::Cacheable,
        )
        .await
        .expect_err("no node can check the cut's history window");
    assert!(matches!(err, crate::Error::Internal { .. }), "{err:?}");
    ctx.set_txn_snapshot(None);

    let mut metadata = vec![scan_task_at(as_of)];
    ctx.pin_statement_cut(
        &mut metadata,
        PlanningPurpose::Metadata,
        PlanCacheEligibility::Cacheable,
    )
    .await
    .expect("a metadata task takes no cut");
}

/// A SELECT planned inside a transaction block reads the block's
/// snapshot, and its plan never enters a plan cache. Outside a block it
/// reads the current state.
#[tokio::test]
async fn a_block_select_reads_the_txn_snapshot() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = std::sync::Arc::new(
        crate::wal::WalManager::open_for_testing(&dir.path().join("test.wal")).expect("wal"),
    );
    let (dispatcher, _data_sides) = crate::bridge::dispatch::Dispatcher::new(1, 64);
    let state = crate::control::state::SharedState::new(dispatcher, wal).expect("state");
    let ctx = QueryContext::for_state(&state);

    let mut autocommit = vec![scan_task()];
    let verdict = ctx
        .pin_statement_cut(
            &mut autocommit,
            PlanningPurpose::Execute,
            PlanCacheEligibility::Cacheable,
        )
        .await
        .expect("pin");
    assert_eq!(verdict, PlanCacheEligibility::Cacheable);
    assert_eq!(scope_of(&autocommit[0]), vec![SystemTimeScope::Current]);

    let snapshot = TxnSnapshotCut {
        ordinal: 42,
        cut_marker: 0,
    };
    ctx.set_txn_snapshot(Some(snapshot));
    let mut in_block = vec![scan_task()];
    let verdict = ctx
        .pin_statement_cut(
            &mut in_block,
            PlanningPurpose::Execute,
            PlanCacheEligibility::Cacheable,
        )
        .await
        .expect("pin");
    assert_eq!(verdict, PlanCacheEligibility::DataDependent);
    assert_eq!(scope_of(&in_block[0]), vec![snapshot.scope()]);

    let mut metadata = vec![scan_task()];
    ctx.pin_statement_cut(
        &mut metadata,
        PlanningPurpose::Metadata,
        PlanCacheEligibility::Cacheable,
    )
    .await
    .expect("pin");
    assert_eq!(scope_of(&metadata[0]), vec![SystemTimeScope::Current]);
    ctx.set_txn_snapshot(None);
}
