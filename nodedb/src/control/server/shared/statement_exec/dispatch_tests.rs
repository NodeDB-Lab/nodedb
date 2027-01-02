use nodedb_physical::physical_plan::{
    DocumentOp, ExchangeMode, ExchangeOp, PhysicalPlan, QueryOp, SetOpKind,
};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};
use nodedb_types::id::TxnId;
use nodedb_types::{DatabaseId, Lsn, QualifiedCollection, SystemTimeScope, TenantId};

use super::*;
use crate::bridge::Status;
use crate::bridge::dispatch::{BridgeResponse, CoreChannelDataSide, Dispatcher};
use crate::control::security::catalog::StoredCollection;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, DatabaseSet, Role};
use crate::types::VShardId;
use crate::wal::WalManager;

fn gather_scan(collection: &str) -> PhysicalPlan {
    PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
        child: Box::new(PhysicalPlan::Document(DocumentOp::Scan {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
            filters: Vec::new(),
            rls_filters: Vec::new(),
            limit: 10,
            offset: 0,
            sort_keys: Vec::new(),
            distinct: false,
            projection: Vec::new(),
            computed_columns: Vec::new(),
            window_functions: Vec::new(),
            system_time: SystemTimeScope::Current,
            valid_at_ms: None,
            prefilter: None,
        })),
        mode: ExchangeMode::Gather {
            as_aggregate: false,
        },
    }))
}

async fn empty_rows_core(state: Arc<SharedState>, mut side: CoreChannelDataSide) {
    loop {
        while let Ok(request) = side.request_rx.try_pop() {
            let request_id = request.inner.request_id;
            let _ = side.response_tx.try_push(BridgeResponse {
                inner: Response {
                    request_id,
                    status: Status::Ok,
                    attempt: 1,
                    partial: false,
                    payload: vec![0x90].into(),
                    watermark_lsn: Lsn::ZERO,
                    error_code: None,
                    stage_vote: None,
                    read_vshards: crate::types::ReadShards::new(),
                    write_set: Vec::new(),
                    read_surrogates: None,
                },
            });
        }
        state.poll_and_route_responses();
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn dispatch_statement_task_preserves_captures_across_resolved_plan() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("dispatch.wal")).expect("wal"));
    let (dispatcher, mut data_sides) = Dispatcher::new(1, 64);
    let side = data_sides.pop().expect("one data side");
    let state = SharedState::new(dispatcher, wal).expect("shared state");
    crate::bootstrap::state_wiring::install_gateway(&state).expect("install gateway");
    let tenant_id = TenantId::new(7);
    for name in ["left_col", "right_col"] {
        let mut stored = StoredCollection::stamped_for_test(tenant_id.as_u64(), name, "tester");
        stored.is_active = true;
        state
            .credentials
            .catalog()
            .put_collection(DatabaseId::DEFAULT, &stored)
            .expect("put collection");
    }

    let core_handle = tokio::spawn(empty_rows_core(Arc::clone(&state), side));
    let task = PhysicalTask {
        tenant_id,
        vshard_id: VShardId::new(0),
        database_id: DatabaseId::DEFAULT,
        plan: PhysicalPlan::Query(QueryOp::SetOp {
            inputs: vec![gather_scan("left_col"), gather_scan("right_col")],
            op: SetOpKind::UnionAll,
            columns: vec![vec!["x".into()], vec!["x".into()]],
            computed: Vec::new(),
        }),
        post_set_op: PostSetOp::None,
        txn_id: Some(TxnId::new(1)),
    };
    let identity = AuthenticatedIdentity::new_regular(
        100,
        "user",
        tenant_id,
        AuthMethod::Trust,
        vec![Role::TenantAdmin],
        None,
        DatabaseSet::All,
    );

    let out = dispatch_statement_task(&state, &identity, task)
        .await
        .expect("dispatch set_op task");
    core_handle.abort();

    assert_eq!(out.distributed_reads.len(), 2);
}
