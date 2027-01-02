use super::*;
use std::future::Future;
use std::pin::Pin;
use std::sync::Mutex;

use crate::bridge::envelope::{Payload, Response, Status};
use crate::control::server::shared::session::store::SessionStore;
use crate::types::{DatabaseId, Lsn, RequestId};

/// A `TxnDataPlane` that records every dispatched overlay meta-op (per vShard)
/// instead of touching a real core.
#[derive(Default)]
struct RecordingDp {
    ops: Mutex<Vec<(VShardId, MetaOp)>>,
}

impl TxnDataPlane for RecordingDp {
    fn dispatch_no_wal<'a>(
        &'a self,
        task: PhysicalTask,
    ) -> Pin<Box<dyn Future<Output = crate::Result<Response>> + Send + 'a>> {
        if let PhysicalPlan::Meta(op) = &task.plan {
            self.ops.lock().unwrap().push((task.vshard_id, op.clone()));
        }
        Box::pin(async move {
            Ok(Response {
                request_id: RequestId::new(1),
                status: Status::Ok,
                attempt: 1,
                partial: false,
                payload: Payload::empty(),
                watermark_lsn: Lsn::ZERO,
                error_code: None,
                stage_vote: None,
                read_vshards: crate::types::ReadShards::new(),
                write_set: Vec::new(),
                read_surrogates: None,
            })
        })
    }

    fn event_source(&self) -> crate::event::EventSource {
        crate::event::EventSource::User
    }
}

/// A `TxnDataPlane` whose every dispatch fails.
struct FailingDp;

impl TxnDataPlane for FailingDp {
    fn dispatch_no_wal<'a>(
        &'a self,
        _task: PhysicalTask,
    ) -> Pin<Box<dyn Future<Output = crate::Result<Response>> + Send + 'a>> {
        Box::pin(async {
            Err(crate::Error::Internal {
                detail: "core unreachable".into(),
            })
        })
    }

    fn event_source(&self) -> crate::event::EventSource {
        crate::event::EventSource::User
    }
}

#[tokio::test]
async fn a_failed_overlay_mark_aborts_the_block() {
    let store = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5203".parse().unwrap();
    store.ensure_session(addr);
    store.begin(addr).unwrap();
    assert!(store.buffer_write(addr, staged_task(3)));

    let result = run_savepoint(
        &store,
        SessionId::from(&addr),
        TenantId::new(1),
        &FailingDp,
        "s1",
    )
    .await;
    assert!(matches!(
        result,
        Err(SavepointError::OverlayDispatch { .. })
    ));
    assert_eq!(store.transaction_state(addr), TransactionState::Failed);
}

/// A benign staged write task homed on `vshard`. The plan content is irrelevant
/// to overlay teardown — only the vShard it stages to is tracked.
fn staged_task(vshard: u32) -> PhysicalTask {
    PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(vshard),
        database_id: DatabaseId::DEFAULT,
        plan: PhysicalPlan::Meta(MetaOp::WalAppend {
            payload: Vec::new(),
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }
}

/// The mark goes through each vShard staged at the savepoint. The rewind
/// goes through each vShard staged at the rollback, all under the one
/// savepoint id, so each core rewinds to its own record. A core that
/// hosts vShard 3 and vShard 9 rewinds to the same record through both.
#[tokio::test]
async fn rollback_to_savepoint_rewinds_every_staged_vshard_to_the_savepoint_id() {
    let store = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5201".parse().unwrap();
    store.ensure_session(addr);
    store.begin(addr).unwrap();
    let tenant = TenantId::new(1);
    let dp = RecordingDp::default();

    // Stage on vShard 3, then SAVEPOINT: only vShard 3 is marked.
    assert!(store.buffer_write(addr, staged_task(3)));
    run_savepoint(&store, SessionId::from(&addr), tenant, &dp, "s1")
        .await
        .expect("savepoint");

    // Stage on vShard 9 AFTER the savepoint.
    assert!(store.buffer_write(addr, staged_task(9)));

    run_rollback_to_savepoint(&store, SessionId::from(&addr), tenant, &dp, "s1")
        .await
        .expect("rollback to savepoint");

    let ops = dp.ops.lock().unwrap();
    let marks: Vec<(u32, u64)> = ops
        .iter()
        .filter_map(|(v, op)| match op {
            MetaOp::MarkSavepoint { savepoint, .. } => Some((v.as_u32(), *savepoint)),
            _ => None,
        })
        .collect();
    let [(3, savepoint)] = marks.as_slice() else {
        panic!("only the vShard staged at the savepoint is marked: {marks:?}");
    };
    let rewinds: Vec<(u32, u64)> = ops
        .iter()
        .filter_map(|(v, op)| match op {
            MetaOp::RollbackToSavepoint { savepoint, .. } => Some((v.as_u32(), *savepoint)),
            _ => None,
        })
        .collect();
    assert_eq!(
        rewinds,
        vec![(3, *savepoint), (9, *savepoint)],
        "every staged vShard rewinds under the savepoint's id"
    );
}

/// A later savepoint gets a larger id, so a core can drop the records of
/// the savepoints a rewind destroys.
#[tokio::test]
async fn a_later_savepoint_gets_a_larger_id() {
    let store = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5204".parse().unwrap();
    store.ensure_session(addr);
    store.begin(addr).unwrap();
    let tenant = TenantId::new(1);
    let dp = RecordingDp::default();
    assert!(store.buffer_write(addr, staged_task(2)));

    for name in ["s1", "s2"] {
        run_savepoint(&store, SessionId::from(&addr), tenant, &dp, name)
            .await
            .expect("savepoint");
    }

    let ids: Vec<u64> = dp
        .ops
        .lock()
        .unwrap()
        .iter()
        .filter_map(|(_, op)| match op {
            MetaOp::MarkSavepoint { savepoint, .. } => Some(*savepoint),
            _ => None,
        })
        .collect();
    assert!(
        matches!(ids.as_slice(), [first, second] if first < second),
        "{ids:?}"
    );
}

#[tokio::test]
async fn an_aborted_block_refuses_savepoint_and_release_until_rollback_to() {
    let store = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5202".parse().unwrap();
    store.ensure_session(addr);
    store.begin(addr).unwrap();
    let session = SessionId::from(&addr);
    let tenant = TenantId::new(1);
    let dp = RecordingDp::default();

    run_savepoint(&store, session, tenant, &dp, "s1")
        .await
        .expect("savepoint in a usable block");
    store.fail_transaction(addr);

    assert!(matches!(
        run_savepoint(&store, session, tenant, &dp, "s2").await,
        Err(SavepointError::TransactionAborted)
    ));
    assert!(matches!(
        run_release_savepoint(&store, session, "s1"),
        Err(SavepointError::TransactionAborted)
    ));

    run_rollback_to_savepoint(&store, session, tenant, &dp, "s1")
        .await
        .expect("rollback to savepoint in an aborted block");
    assert_eq!(store.transaction_state(addr), TransactionState::InBlock);
    run_release_savepoint(&store, session, "s1").expect("release after rollback to");
}

/// Each savepoint refusal reaches every transport as its typed code.
#[tokio::test]
async fn savepoint_refusals_convert_to_their_transaction_codes() {
    use nodedb_types::error::ErrorCode;

    let store = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5205".parse().unwrap();
    store.ensure_session(addr);
    let session = SessionId::from(&addr);
    let tenant = TenantId::new(1);
    let dp = RecordingDp::default();
    let code = |e: SavepointError| crate::error_classify::classify(&crate::Error::from(e)).code();

    let outside = run_savepoint(&store, session, tenant, &dp, "s1").await;
    let outside = outside.expect_err("SAVEPOINT outside a block");
    assert!(matches!(
        outside,
        SavepointError::NoActiveTransaction {
            statement: SAVEPOINT
        }
    ));
    assert_eq!(code(outside), ErrorCode::NO_ACTIVE_SQL_TRANSACTION);
    let rollback_to = run_rollback_to_savepoint(&store, session, tenant, &dp, "s1").await;
    assert_eq!(
        code(rollback_to.expect_err("ROLLBACK TO outside a block")),
        ErrorCode::NO_ACTIVE_SQL_TRANSACTION
    );

    store.begin(addr).unwrap();
    let unknown = run_rollback_to_savepoint(&store, session, tenant, &dp, "missing").await;
    assert_eq!(
        code(unknown.expect_err("unknown savepoint")),
        ErrorCode::INVALID_SAVEPOINT_SPECIFICATION
    );

    store.fail_transaction(addr);
    let aborted = run_release_savepoint(&store, session, "s1");
    assert_eq!(
        code(aborted.expect_err("RELEASE in an aborted block")),
        ErrorCode::IN_FAILED_SQL_TRANSACTION
    );
}

#[test]
fn deferred_commit_offset_accepts_event_and_whole_write_tokens() {
    let canonical = parse_deferred_offset(
        "COMMIT OFFSET PARTITION 2 AT 0:42:7 ON orders CONSUMER GROUP analytics",
        "COMMIT OFFSET PARTITION 2 AT 0:42:7 ON ORDERS CONSUMER GROUP ANALYTICS",
    )
    .unwrap()
    .unwrap();
    let DeferredOffsetCmd::Single { offset, .. } = canonical else {
        panic!("expected single offset commit");
    };
    assert_eq!(offset, CdcOffset::new(42, 7));

    let whole_write = parse_deferred_offset(
        "COMMIT OFFSET PARTITION 2 AT 0:42 ON orders CONSUMER GROUP analytics",
        "COMMIT OFFSET PARTITION 2 AT 0:42 ON ORDERS CONSUMER GROUP ANALYTICS",
    )
    .unwrap()
    .unwrap();
    let DeferredOffsetCmd::Single { offset, .. } = whole_write else {
        panic!("expected single offset commit");
    };
    assert_eq!(offset, CdcOffset::whole_index(42));
}

#[test]
fn deferred_commit_offset_refuses_a_bad_partition_or_offset_with_a_typed_error() {
    let bad_partition = parse_deferred_offset(
        "COMMIT OFFSET PARTITION x AT 0:1 ON s CONSUMER GROUP g",
        "COMMIT OFFSET PARTITION X AT 0:1 ON S CONSUMER GROUP G",
    );
    assert!(matches!(
        bad_partition,
        Err(DeferredOffsetError::InvalidPartition(ref p)) if p == "x"
    ));
    let bad_offset = parse_deferred_offset(
        "COMMIT OFFSET PARTITION 1 AT 42 ON s CONSUMER GROUP g",
        "COMMIT OFFSET PARTITION 1 AT 42 ON S CONSUMER GROUP G",
    );
    let Err(error) = bad_offset else {
        panic!("a one-part offset must be refused");
    };
    assert!(matches!(error, DeferredOffsetError::InvalidOffset(_)));
    assert!(matches!(
        crate::Error::from(error),
        crate::Error::BadRequest { .. }
    ));
}

#[tokio::test]
async fn dispatch_overlay_savepoint_threads_txn_id_and_surfaces_status_error() {
    #[derive(Default)]
    struct TxnIdDp {
        seen_txn_ids: Mutex<Vec<Option<crate::types::TxnId>>>,
        fail_status: bool,
    }

    impl TxnDataPlane for TxnIdDp {
        fn dispatch_no_wal<'a>(
            &'a self,
            task: PhysicalTask,
        ) -> Pin<Box<dyn Future<Output = crate::Result<Response>> + Send + 'a>> {
            self.seen_txn_ids.lock().unwrap().push(task.txn_id);
            let fail = self.fail_status;
            Box::pin(async move {
                Ok(Response {
                    request_id: RequestId::new(1),
                    status: if fail { Status::Error } else { Status::Ok },
                    attempt: 1,
                    partial: false,
                    payload: Payload::empty(),
                    watermark_lsn: Lsn::ZERO,
                    error_code: fail.then(|| {
                        Box::new(crate::bridge::envelope::ErrorCode::Internal {
                            detail: "overlay boom".into(),
                        })
                    }),
                    stage_vote: None,
                    read_vshards: crate::types::ReadShards::new(),
                    write_set: Vec::new(),
                    read_surrogates: None,
                })
            })
        }

        fn event_source(&self) -> crate::event::EventSource {
            crate::event::EventSource::User
        }
    }

    let store = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5206".parse().unwrap();
    store.ensure_session(addr);
    store.begin(addr).unwrap();
    let expected_txn_id = store.tx_id(addr).expect("txn id");
    assert!(store.buffer_write(addr, staged_task(4)));

    let dp = TxnIdDp::default();
    run_savepoint(
        &store,
        SessionId::from(&addr),
        TenantId::new(1),
        &dp,
        "sp_id",
    )
    .await
    .expect("savepoint");
    assert_eq!(
        *dp.seen_txn_ids.lock().unwrap(),
        vec![Some(expected_txn_id)]
    );

    let error_dp = TxnIdDp {
        seen_txn_ids: Mutex::new(Vec::new()),
        fail_status: true,
    };
    let err = run_savepoint(
        &store,
        SessionId::from(&addr),
        TenantId::new(1),
        &error_dp,
        "sp_fail",
    )
    .await
    .expect_err("Status::Error must fail savepoint");
    assert!(matches!(err, SavepointError::OverlayDispatch { .. }));
    assert_eq!(store.transaction_state(addr), TransactionState::Failed);
}
