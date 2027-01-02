use std::future::Future;
use std::pin::Pin;

use super::*;
use crate::bridge::envelope::Response;
use crate::control::planner::calvin::{DispatchClass, classify_dispatch};
use crate::control::security::identity::{DatabaseSet, Role};
use crate::control::server::shared::session::read_set::{EngineTag, ReadKey, ReadSetEntry};
use crate::types::{DatabaseId, TenantId, VShardId};
use nodedb_physical::physical_task::PhysicalTask;

/// A Data Plane a read-only commit never reaches.
struct UnreachedDp;

impl TxnDataPlane for UnreachedDp {
    fn dispatch_no_wal<'a>(
        &'a self,
        _task: PhysicalTask,
    ) -> Pin<Box<dyn Future<Output = crate::Result<Response>> + Send + 'a>> {
        Box::pin(async {
            Err(crate::Error::Internal {
                detail: "a read-only commit dispatches nothing".into(),
            })
        })
    }

    fn event_source(&self) -> crate::event::EventSource {
        crate::event::EventSource::User
    }
}

fn identity() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_internal_service(
        0,
        "_commit_test",
        TenantId::new(1),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    )
}

fn homed_read(home: u32) -> ReadSetEntry {
    ReadSetEntry {
        engine: EngineTag::Graph,
        database_id: DatabaseId::DEFAULT,
        tenant_id: TenantId::new(1),
        collection: String::new(),
        key: ReadKey::Predicate,
        observed_at: None,
        home: Some(VShardId::new(home)),
    }
}

/// A read-only block read one snapshot, so its COMMIT validates nothing
/// and dispatches nothing: no leader is asked about any read.
#[tokio::test]
async fn a_read_only_commit_skips_validation() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = std::sync::Arc::new(
        crate::wal::WalManager::open_for_testing(&dir.path().join("test.wal")).expect("wal"),
    );
    let (dispatcher, _data_sides) = crate::bridge::dispatch::Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("state");
    let sessions = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5320".parse().expect("addr");
    sessions.ensure_session(addr);
    sessions.begin(addr).expect("begin");
    let id = SessionId::from(&addr);
    sessions.record_read_entries(id, vec![homed_read(3), homed_read(9)]);

    let outcome = run_commit(&sessions, id, &identity(), &state, &UnreachedDp).await;
    assert!(
        matches!(outcome, CommitOutcome::Committed),
        "a read-only block commits without validation"
    );
    assert!(!sessions.is_in_transaction_block(addr));
}

/// COMMIT of an aborted block runs the ROLLBACK sequence: it reports
/// `RolledBack`, and the buffered write never dispatches.
#[tokio::test]
async fn commit_of_an_aborted_block_rolls_it_back() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = std::sync::Arc::new(
        crate::wal::WalManager::open_for_testing(&dir.path().join("test.wal")).expect("wal"),
    );
    let (dispatcher, _data_sides) = crate::bridge::dispatch::Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("state");
    let sessions = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5321".parse().expect("addr");
    sessions.ensure_session(addr);
    sessions.begin(addr).expect("begin");
    assert!(sessions.buffer_write(
        addr,
        PhysicalTask {
            tenant_id: TenantId::new(1),
            vshard_id: VShardId::new(3),
            database_id: DatabaseId::DEFAULT,
            plan: crate::bridge::envelope::PhysicalPlan::Meta(
                nodedb_physical::physical_plan::MetaOp::WalAppend {
                    payload: Vec::new()
                },
            ),
            post_set_op: nodedb_physical::physical_task::PostSetOp::None,
            txn_id: None,
        },
    ));
    sessions.fail_transaction(addr);
    let id = SessionId::from(&addr);

    struct DropOnlyDp;
    impl TxnDataPlane for DropOnlyDp {
        fn dispatch_no_wal<'a>(
            &'a self,
            task: PhysicalTask,
        ) -> Pin<Box<dyn Future<Output = crate::Result<Response>> + Send + 'a>> {
            Box::pin(async move {
                match task.plan {
                    crate::bridge::envelope::PhysicalPlan::Meta(
                        nodedb_physical::physical_plan::MetaOp::DropTxnOverlay { .. },
                    ) => Ok(Response {
                        request_id: nodedb_types::id::RequestId::new(1),
                        status: crate::bridge::envelope::Status::Ok,
                        attempt: 1,
                        partial: false,
                        payload: crate::bridge::envelope::Payload::empty(),
                        watermark_lsn: nodedb_types::Lsn::ZERO,
                        error_code: None,
                        stage_vote: None,
                        read_vshards: crate::types::ReadShards::new(),
                        write_set: Vec::new(),
                        read_surrogates: None,
                    }),
                    other => Err(crate::Error::Internal {
                        detail: format!("unexpected plan dispatched on aborted commit: {other:?}"),
                    }),
                }
            })
        }

        fn event_source(&self) -> crate::event::EventSource {
            crate::event::EventSource::User
        }
    }

    let outcome = run_commit(&sessions, id, &identity(), &state, &DropOnlyDp).await;
    assert!(matches!(outcome, CommitOutcome::RolledBack));
    assert_eq!(sessions.transaction_state(addr), TransactionState::Idle);
    assert!(sessions.buffered_tasks(id).is_empty());
}

/// A homed read enlists its home vShard: a write on one vShard and a
/// homed read on another commit as one multi-participant transaction,
/// on a single node too.
#[test]
fn a_homed_read_enlists_its_vshard() {
    let write = PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(3),
        database_id: DatabaseId::DEFAULT,
        plan: crate::bridge::envelope::PhysicalPlan::Kv(
            nodedb_physical::physical_plan::KvOp::Put {
                declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
                collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
                key: b"k".to_vec(),
                value: b"v".to_vec(),
                ttl_ms: 0,
                surrogate: nodedb_types::Surrogate::new(1),
                rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
                returning: None,
                rls_filters: Vec::new(),
                provenance: None,
            },
        ),
        post_set_op: nodedb_physical::physical_task::PostSetOp::None,
        txn_id: None,
    };
    let reads = [homed_read(9)];
    let read_vshards = read_vshards_of(&reads).expect("read vShards");
    assert!(read_vshards.contains(&9));
    match classify_dispatch(std::slice::from_ref(&write), &read_vshards) {
        DispatchClass::MultiShard { vshards } => {
            assert!(vshards.contains(&3) && vshards.contains(&9));
        }
        DispatchClass::SingleShard { .. } => {
            panic!("a homed read on another vShard must enlist it")
        }
    }
}

#[tokio::test]
async fn dp_staged_only_commit_enters_write_branch_and_checks_fence() {
    use crate::control::lease::QueryLeaseScope;
    use crate::control::security::catalog::StoredCollection;
    use crate::control::server::shared::session::state::DpStagedMarker;
    use nodedb_cluster::calvin::types::IncarnationKind;
    use nodedb_cluster::{DescriptorId, DescriptorKind};
    use std::sync::Arc;

    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(
        crate::wal::WalManager::open_for_testing(&dir.path().join("dp-run.wal")).expect("wal"),
    );
    let (dispatcher, _data_sides) = crate::bridge::dispatch::Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("state");

    let mut stored = StoredCollection::stamped_for_test(1, "orders", "owner");
    stored.descriptor_version = 4;
    state
        .credentials
        .catalog()
        .put_collection(DatabaseId::DEFAULT, &stored)
        .expect("put collection");
    let desc = DescriptorId::new(
        DatabaseId::DEFAULT.as_u64(),
        1,
        DescriptorKind::Collection,
        "orders",
    );
    state.lease_refcount.increment(&desc, 3);
    let stale = Arc::new(QueryLeaseScope::new(vec![(desc, 3)], &state).expect("stale scope"));

    let sessions = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5322".parse().expect("addr");
    sessions.ensure_session(addr);
    sessions.begin(addr).expect("begin");
    assert!(sessions.record_dp_staged(
        addr,
        DpStagedMarker {
            vshard_id: VShardId::new(3),
            database_id: DatabaseId::DEFAULT,
            collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "orders"),
            incarnation_kind: IncarnationKind::Collection,
            sum_targets: Vec::new(),
            adds_storage: true,
            lease_scope: Some(stale),
        },
    ));
    let fenced = run_commit(
        &sessions,
        SessionId::from(&addr),
        &identity(),
        &state,
        &UnreachedDp,
    )
    .await;
    assert!(matches!(
        fenced,
        CommitOutcome::Aborted {
            reason: AbortReason::SchemaChanged { .. }
        }
    ));
    assert!(sessions.dp_staged_markers(addr).is_empty());
    assert_eq!(sessions.transaction_state(addr), TransactionState::Idle);
}

#[tokio::test]
async fn aborted_commit_runs_full_rollback_cleanup_for_notifies_and_cursors() {
    use crate::control::server::response_shape::types::ShapedRows;

    let dir = tempfile::tempdir().expect("tempdir");
    let wal = std::sync::Arc::new(
        crate::wal::WalManager::open_for_testing(&dir.path().join("aborted-cleanup.wal"))
            .expect("wal"),
    );
    let (dispatcher, _data_sides) = crate::bridge::dispatch::Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("state");
    let sessions = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5324".parse().expect("addr");
    sessions.ensure_session(addr);
    sessions.begin(addr).expect("begin");
    sessions.buffer_notify(addr, DatabaseId::DEFAULT, "ev".into(), "msg".into());
    sessions.declare_cursor(
        addr,
        "cur_no_hold".into(),
        ShapedRows::text_rows(vec!["x".into()], Vec::new()),
        false,
        false,
    );
    sessions.declare_cursor(
        addr,
        "cur_with_hold".into(),
        ShapedRows::text_rows(vec!["x".into()], Vec::new()),
        false,
        true,
    );
    sessions.fail_transaction(addr);

    let outcome = run_commit(
        &sessions,
        SessionId::from(&addr),
        &identity(),
        &state,
        &UnreachedDp,
    )
    .await;
    assert!(matches!(outcome, CommitOutcome::RolledBack));
    assert_eq!(sessions.transaction_state(addr), TransactionState::Idle);
    assert!(sessions.fetch_cursor(addr, "cur_no_hold", 1).is_err());
    assert!(sessions.fetch_cursor(addr, "cur_with_hold", 1).is_ok());
    sessions.read_session(addr, |s| {
        assert!(
            s.pending_notifies.is_empty(),
            "aborted COMMIT must discard pending NOTIFYs"
        );
    });
}
