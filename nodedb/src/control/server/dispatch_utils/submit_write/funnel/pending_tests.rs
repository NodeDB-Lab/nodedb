use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::{Mutex, oneshot};

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::bridge::envelope::{Payload, Response, Status};
use crate::control::server::dispatch_utils::submit_write::funnel::answer::Answer;
use crate::control::server::dispatch_utils::submit_write::funnel::dispatch::HeldGuards;
use crate::control::server::dispatch_utils::submit_write::funnel::late_parts::LateParts;
use crate::control::server::shared::write_admission::WriteOrder;
use crate::control::server::wal_dispatch::GroupOrigin;
use crate::types::{DatabaseId, Lsn, RequestId, TenantId, VShardId};
use crate::wal::WalManager;

fn test_response() -> Response {
    Response {
        request_id: RequestId::new(1),
        status: Status::Error,
        attempt: 0,
        partial: false,
        payload: Payload::empty(),
        watermark_lsn: Lsn::new(0),
        read_vshards: Default::default(),
        error_code: None,
        stage_vote: None,
        write_set: Vec::new(),
        read_surrogates: None,
    }
}

fn test_pending(
    state: &Arc<SharedState>,
    order_lock: Arc<Mutex<()>>,
) -> (PendingWrite, oneshot::Sender<Response>) {
    let req_id = RequestId::new(1);
    let rx = state.tracker.register(req_id);
    let (late_tx, late_rx) = oneshot::channel();
    let guard = order_lock.try_lock_owned().expect("lock order mutex");
    let input = ResponsePhaseInput {
        request_id: req_id,
        answer: Answer::Unminted {
            rx,
            deadline: None,
            max_result_bytes: 1024,
        },
        max_result_bytes: 1024,
        deadline: None,
        dispatch_started: Instant::now(),
        tenant_id: TenantId::new(1),
        database_id: DatabaseId::DEFAULT,
        vshard_id: VShardId::new(0),
        wal_lsn: None,
        group_origin: Some(GroupOrigin { lsn: Lsn::new(1) }),
        upstream_commit_hlc: None,
        apply_key: 0,
        event_source: crate::event::EventSource::User,
        post_apply: Some("c".into()),
        funnel_redo_engine: None,
        change_set: None,
        change_marker: None,
        deferred_guards: Some(HeldGuards {
            _admission: None,
            _order: Some(guard),
            _unscheduled: None,
            _write_order: WriteOrder::default(),
        }),
        user_write: None,
        late_parts: Some(LateParts {
            response: late_rx,
            wal: Arc::clone(&state.wal),
            tenant_id: TenantId::new(1),
            vshard_id: VShardId::new(0),
            database_id: DatabaseId::DEFAULT,
            collection: "c".into(),
            origin: GroupOrigin { lsn: Lsn::new(1) },
            apply_key: 0,
            event_source: crate::event::EventSource::User,
            commit_hlc: None,
        }),
    };
    (PendingWrite::dispatched(input), late_tx)
}

async fn test_state() -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tmpdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("test.wal")).expect("wal"));
    let (dispatcher, _) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("state");
    (state, dir)
}

#[tokio::test]
async fn dropping_pending_write_spawns_late_parts_and_holds_guards() {
    let (state, _dir) = test_state().await;
    let order_lock = Arc::new(Mutex::new(()));
    let (pending, late_tx) = test_pending(&state, Arc::clone(&order_lock));

    drop(pending);
    tokio::task::yield_now().await;

    assert!(
        order_lock.try_lock().is_err(),
        "deferred guard must stay held until late_parts completes"
    );
    assert!(
        !late_tx.is_closed(),
        "late_parts receiver must stay open in spawned task"
    );

    let _ = late_tx.send(test_response());
    for _ in 0..20 {
        if order_lock.try_lock().is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("deferred guard was not released after late_parts completed");
}

#[tokio::test]
async fn cancelling_pending_write_finish_spawns_late_parts_and_holds_guards() {
    let (state, _dir) = test_state().await;
    let order_lock = Arc::new(Mutex::new(()));
    let (pending, late_tx) = test_pending(&state, Arc::clone(&order_lock));

    let timed_out = tokio::time::timeout(Duration::from_millis(10), pending.finish(&state)).await;
    assert!(timed_out.is_err(), "finish should time out while waiting");
    tokio::task::yield_now().await;

    assert!(
        order_lock.try_lock().is_err(),
        "deferred guard must stay held after finish is cancelled"
    );
    assert!(
        !late_tx.is_closed(),
        "late_parts receiver must stay open after finish is cancelled"
    );

    let _ = late_tx.send(test_response());
    for _ in 0..20 {
        if order_lock.try_lock().is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("deferred guard was not released after late_parts completed");
}
