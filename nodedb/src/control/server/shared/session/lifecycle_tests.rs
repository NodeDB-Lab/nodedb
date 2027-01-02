use super::*;
use std::future::Future;
use std::pin::Pin;
use std::sync::Mutex;

use crate::bridge::envelope::{Payload, PhysicalPlan, Response, Status};
use crate::control::security::identity::DatabaseSet;
use crate::types::{DatabaseId, Lsn, RequestId, TenantId, VShardId};
use nodedb_physical::physical_plan::MetaOp;
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

/// `run_begin` enters the block and takes no snapshot: the block's first
/// statement takes it.
#[tokio::test]
async fn run_begin_enters_the_block_without_a_snapshot() {
    let store = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5100".parse().unwrap();
    store.ensure_session(addr);
    run_begin(&store, SessionId::from(&addr)).unwrap();
    assert_eq!(
        store.transaction_state(addr),
        super::super::state::TransactionState::InBlock
    );
    assert_eq!(store.tx_snapshot(addr), None);
    store.commit(addr);
}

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

fn test_identity() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_internal_service(
        1,
        "tester",
        TenantId::new(1),
        Vec::new(),
        true,
        None,
        DatabaseSet::All,
    )
}

/// ROLLBACK of a transaction that staged writes to TWO vShards must drop the
/// staging overlay on BOTH — the pre-fix single-`tx_vshard` code leaked the
/// second core's overlay.
#[tokio::test]
async fn multi_vshard_rollback_drops_every_overlay() {
    use crate::bridge::dispatch::Dispatcher;
    use crate::wal::WalManager;

    let dir = tempfile::tempdir().unwrap();
    let wal =
        std::sync::Arc::new(WalManager::open_for_testing(&dir.path().join("test.wal")).unwrap());
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).unwrap();

    let store = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5200".parse().unwrap();
    store.ensure_session(addr);
    run_begin(&store, SessionId::from(&addr)).unwrap();

    // Stage to two distinct vShards/cores.
    assert!(store.buffer_write(addr, staged_task(3)));
    assert!(store.buffer_write(addr, staged_task(9)));

    let identity = test_identity();
    let dp = RecordingDp::default();
    run_rollback(&store, SessionId::from(&addr), &identity, &state, &dp)
        .await
        .expect("rollback releases both overlays");

    let ops = dp.ops.lock().unwrap();
    let drops: Vec<VShardId> = ops
        .iter()
        .filter_map(|(v, op)| matches!(op, MetaOp::DropTxnOverlay { .. }).then_some(*v))
        .collect();
    assert!(drops.contains(&VShardId::new(3)), "core A overlay dropped");
    assert!(
        drops.contains(&VShardId::new(9)),
        "core B overlay dropped (would leak pre-fix)"
    );
    assert_eq!(drops.len(), 2, "exactly the two staged overlays dropped");
}
