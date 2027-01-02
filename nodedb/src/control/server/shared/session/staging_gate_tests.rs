// SPDX-License-Identifier: BUSL-1.1

use nodedb_physical::physical_plan::{DocumentOp, KvOp};
use nodedb_types::{ReturningColumns, ReturningSpec};

use super::*;
use crate::bridge::envelope::Payload;
use crate::control::server::shared::sql::staging_predicates::StagedTagKind;
use crate::data::executor::response_codec::StagedReturningReply;

fn shared_state(dir: &tempfile::TempDir) -> std::sync::Arc<SharedState> {
    let wal = std::sync::Arc::new(
        crate::wal::WalManager::open_for_testing(&dir.path().join("test.wal")).expect("wal"),
    );
    let (dispatcher, _data_sides) = crate::bridge::dispatch::Dispatcher::new(1, 64);
    SharedState::new(dispatcher, wal).expect("state")
}

fn identity() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_internal_service(
        0,
        "_staging_gate_test",
        TenantId::new(1),
        vec![crate::control::security::identity::Role::Superuser],
        true,
        None,
        crate::control::security::identity::DatabaseSet::All,
    )
}

fn unbufferable_write() -> PhysicalTask {
    PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        database_id: DatabaseId::DEFAULT,
        plan: PhysicalPlan::Kv(KvOp::ResolvedWrite {
            mutations: Vec::new(),
            response_payload: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }
}

fn batch_insert_task(vshard: u32, returning: Option<ReturningSpec>) -> PhysicalTask {
    PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(vshard),
        database_id: DatabaseId::DEFAULT,
        plan: PhysicalPlan::Document(DocumentOp::BatchInsert {
            collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "orders"),
            documents: vec![("o1".into(), Vec::new()), ("o2".into(), Vec::new())],
            if_absent: false,
            surrogates: vec![
                nodedb_types::Surrogate::new(1),
                nodedb_types::Surrogate::new(2),
            ],
            returning,
            rls_filters: Vec::new(),
            resolved_sum_targets: Vec::new(),
            deferred_sum_targets: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            valid_times: vec![Default::default(); 2],
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }
}

async fn refuse_dispatch(_task: PhysicalTask) -> crate::Result<Response> {
    Err(crate::Error::Internal {
        detail: "the gate dispatches nothing for this write".into(),
    })
}

fn ok_response(payload: Vec<u8>) -> Response {
    Response {
        request_id: crate::types::RequestId::new(1),
        status: Status::Ok,
        attempt: 1,
        partial: false,
        payload: Payload::from_vec(payload),
        watermark_lsn: crate::types::Lsn::new(1),
        error_code: None,
        stage_vote: None,
        read_vshards: crate::types::ReadShards::new(),
        write_set: Vec::new(),
        read_surrogates: None,
    }
}

#[tokio::test]
async fn an_unbufferable_write_is_refused_inside_a_block() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = shared_state(&dir);
    let sessions = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5310".parse().expect("addr");
    sessions.ensure_session(addr);
    sessions.begin(addr).expect("begin");
    let task = unbufferable_write();
    assert!(plan_is_write(&task.plan));
    assert!(!plan_requires_txn_buffering(&task.plan));

    let routed = route_in_tx_write(
        &state,
        &identity(),
        &sessions,
        SessionId::from(&addr),
        task,
        refuse_dispatch,
    )
    .await;
    match routed {
        Err(StagingGateError::Dispatch(crate::Error::NotInTransactionBlock { statement })) => {
            assert!(statement.contains("non-transactional write"), "{statement}");
        }
        Err(StagingGateError::Dispatch(other)) => panic!("unexpected error: {other}"),
        Err(StagingGateError::Rejected { code }) => panic!("unexpected rejection: {code:?}"),
        Ok(_) => panic!("a block must refuse a write it cannot buffer"),
    }
    assert_eq!(
        sessions.buffered_tasks(addr).len(),
        0,
        "nothing is buffered"
    );
}

#[tokio::test]
async fn an_unbufferable_write_applies_outside_a_block() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = shared_state(&dir);
    let sessions = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5311".parse().expect("addr");
    sessions.ensure_session(addr);

    let routed = route_in_tx_write(
        &state,
        &identity(),
        &sessions,
        SessionId::from(&addr),
        unbufferable_write(),
        refuse_dispatch,
    )
    .await;
    assert!(matches!(routed, Ok(InTxnRoute::Autocommit(_))));
}

#[tokio::test]
async fn stage_dp_batch_insert_stages_locally_without_buffering() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = shared_state(&dir);
    let sessions = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5312".parse().expect("addr");
    sessions.ensure_session(addr);
    sessions.begin(addr).expect("begin");

    let count_payload =
        nodedb_types::json_to_msgpack(&serde_json::json!({ "affected": 2 })).expect("encode");
    let outcome = stage_dp_batch_insert(
        &state,
        &sessions,
        SessionId::from(&addr),
        batch_insert_task(0, None),
        |stage_task| {
            let count_payload = count_payload.clone();
            async move {
                assert!(matches!(
                    stage_task.plan,
                    PhysicalPlan::Meta(MetaOp::StageWrite { .. })
                ));
                Ok(ok_response(count_payload))
            }
        },
    )
    .await;
    let outcome = match outcome {
        Ok(o) => o,
        Err(StagingGateError::Dispatch(e)) => panic!("unexpected dispatch error: {e}"),
        Err(StagingGateError::Rejected { code }) => panic!("unexpected rejection: {code:?}"),
    };
    assert_eq!(outcome.kind, StagedTagKind::Insert);
    assert_eq!(outcome.affected, 2);
    assert!(outcome.returning_rows.is_empty());
    assert!(
        sessions.buffered_tasks(addr).is_empty(),
        "DP-staged pages do not enter tx_buffer"
    );
}

#[tokio::test]
async fn stage_dp_batch_insert_returns_not_leader_when_remote() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut state = shared_state(&dir);
    let routing = std::sync::Arc::new(std::sync::RwLock::new(
        nodedb_cluster::RoutingTable::uniform(2, &[9, 10], 2),
    ));
    std::sync::Arc::get_mut(&mut state)
        .expect("sole")
        .cluster_routing = Some(routing);
    let sessions = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5313".parse().expect("addr");
    sessions.ensure_session(addr);
    sessions.begin(addr).expect("begin");

    let res = stage_dp_batch_insert(
        &state,
        &sessions,
        SessionId::from(&addr),
        batch_insert_task(0, None),
        refuse_dispatch,
    )
    .await;
    assert!(matches!(
        res,
        Err(StagingGateError::Dispatch(crate::Error::NotLeader { .. }))
    ));
}

#[tokio::test]
async fn stage_dp_batch_insert_decodes_returning_and_maps_status_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = shared_state(&dir);
    let sessions = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5314".parse().expect("addr");
    sessions.ensure_session(addr);
    sessions.begin(addr).expect("begin");

    let returning = Some(ReturningSpec {
        columns: ReturningColumns::Star,
        precommit: None,
    });
    let reply_bytes = zerompk::to_msgpack_vec(&StagedReturningReply {
        affected: 2,
        rows: vec![1, 2, 3],
    })
    .expect("encode reply");
    let outcome = stage_dp_batch_insert(
        &state,
        &sessions,
        SessionId::from(&addr),
        batch_insert_task(0, returning),
        move |_| async move { Ok(ok_response(reply_bytes)) },
    )
    .await;
    let outcome = match outcome {
        Ok(o) => o,
        Err(StagingGateError::Dispatch(e)) => panic!("unexpected dispatch error: {e}"),
        Err(StagingGateError::Rejected { code }) => panic!("unexpected rejection: {code:?}"),
    };
    assert_eq!(outcome.affected, 2);
    assert_eq!(outcome.returning_rows, vec![vec![1, 2, 3]]);

    let err_res = stage_dp_batch_insert(
        &state,
        &sessions,
        SessionId::from(&addr),
        batch_insert_task(0, None),
        |_| async move {
            let mut resp = ok_response(Vec::new());
            resp.status = Status::Error;
            resp.error_code = Some(Box::new(ErrorCode::RejectedConstraint {
                constraint: "unique".into(),
                detail: "dup".into(),
            }));
            Ok(resp)
        },
    )
    .await;
    assert!(matches!(
        err_res,
        Err(StagingGateError::Rejected {
            code: Some(ref code)
        }) if matches!(code, ErrorCode::RejectedConstraint { .. })
    ));
}
