use std::time::{Duration, Instant};

use nodedb_physical::physical_plan::{DocumentOp, MetaOp};
use nodedb_types::QualifiedCollection;

use super::*;
use crate::bridge::dispatch::{BridgeResponse, JournalGroup};
use crate::bridge::envelope::{ErrorCode, PhysicalPlan, Priority, Request, Status};
use crate::data::executor::core_loop::fail_stop::FailStopCause;
use crate::data::executor::core_loop::tests::{make_core, make_request};
use crate::types::{DatabaseId, Lsn};

fn key(name: &str) -> FenceKey {
    FenceKey::Collection {
        db: DatabaseId::DEFAULT,
        name: name.into(),
    }
}

fn keys(names: &[&str]) -> BTreeSet<FenceKey> {
    names.iter().map(|name| key(name)).collect()
}

fn request(id: u64, plan: PhysicalPlan) -> Request {
    Request {
        request_id: RequestId::new(id),
        deadline: Instant::now() + Duration::from_secs(60),
        ..make_request(plan)
    }
}

fn get(collection: &str) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::PointGet {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
        document_id: "d".into(),
        surrogate: None,
        pk_bytes: Vec::new(),
        rls_filters: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        include_version: false,
    })
}

fn put(collection: &str) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::PointPut {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
        document_id: "d".into(),
        value: crate::data::executor::core_loop::tests::doc_value("a", "1"),
        surrogate: nodedb_types::Surrogate::new(1),
        pk_bytes: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
        expected_version: None,
    })
}

fn queue(core: &mut CoreLoop, id: u64, plan: PhysicalPlan) {
    core.task_queue.push(ExecutionTask::new(request(id, plan)));
}

fn answered(resp_rx: &mut nodedb_bridge::buffer::Consumer<BridgeResponse>) -> Vec<(u64, Status)> {
    let mut out = Vec::new();
    while let Ok(resp) = resp_rx.try_pop() {
        out.push((resp.inner.request_id.as_u64(), resp.inner.status));
    }
    out
}

fn ids(answers: &[(u64, Status)]) -> Vec<u64> {
    answers.iter().map(|(id, _)| *id).collect()
}

#[test]
fn a_read_of_an_untouched_collection_runs() {
    let (mut core, _tx, mut rx, _dir) = make_core();
    core.arm_install_fence(keys(&["a"]));
    queue(&mut core, 1, get("b"));
    core.tick();
    assert_eq!(ids(&answered(&mut rx)), vec![1]);
    assert_eq!(core.fence_waiter_count(), 0);
}

#[test]
fn a_read_of_a_fenced_collection_waits_and_runs_after_release() {
    let (mut core, _tx, mut rx, _dir) = make_core();
    core.arm_install_fence(keys(&["a"]));
    queue(&mut core, 2, get("a"));
    core.tick();
    assert!(answered(&mut rx).is_empty());
    assert_eq!(core.fence_waiter_count(), 1);
    assert_eq!(core.pending_count(), 1);

    core.release_install_fence();
    assert!(!core.has_install_fence());
    core.tick();
    assert_eq!(ids(&answered(&mut rx)), vec![2]);
}

#[test]
fn a_write_of_an_untouched_collection_runs_past_a_waiting_read() {
    let (mut core, _tx, mut rx, _dir) = make_core();
    core.arm_install_fence(keys(&["a"]));
    queue(&mut core, 1, get("a"));
    queue(&mut core, 2, put("b"));
    core.tick();
    assert_eq!(ids(&answered(&mut rx)), vec![2]);
    assert_eq!(core.fence_waiter_count(), 1);

    core.release_install_fence();
    core.tick();
    assert_eq!(ids(&answered(&mut rx)), vec![1]);
}

#[test]
fn a_later_write_waits_behind_a_waiting_write_and_release_keeps_arrival_order() {
    let (mut core, _tx, mut rx, _dir) = make_core();
    core.arm_install_fence(keys(&["a"]));
    queue(&mut core, 1, put("a"));
    queue(&mut core, 2, put("b"));
    queue(&mut core, 3, get("b"));
    core.tick();
    // The write of `b` waits behind the waiting write of its vShard, and
    // the read of `b` waits behind the write of `b`.
    assert!(answered(&mut rx).is_empty());
    assert_eq!(core.fence_waiter_count(), 3);

    core.release_install_fence();
    core.tick();
    assert_eq!(ids(&answered(&mut rx)), vec![1, 2, 3]);
}

#[test]
fn a_task_of_another_database_runs_past_the_fence() {
    let (mut core, _tx, mut rx, _dir) = make_core();
    core.arm_install_fence(keys(&["a"]));
    let other = DatabaseId::new(7);
    let plan = PhysicalPlan::Document(DocumentOp::PointGet {
        collection: QualifiedCollection::new(other, "a"),
        document_id: "d".into(),
        surrogate: None,
        pk_bytes: Vec::new(),
        rls_filters: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        include_version: false,
    });

    core.task_queue.push(ExecutionTask::new(Request {
        database_id: other,
        ..request(4, plan)
    }));
    core.tick();
    assert_eq!(ids(&answered(&mut rx)), vec![4]);
}

/// A client's core read keeps its order: a later task waits behind it.
#[test]
fn a_waiting_core_task_holds_every_later_task() {
    let (mut core, _tx, mut rx, _dir) = make_core();
    core.arm_install_fence(BTreeSet::new());
    let list = MetaOp::ListTenantCollections { tenant_id: 1 };
    queue(&mut core, 1, PhysicalPlan::Meta(list));
    queue(&mut core, 2, get("b"));
    queue(&mut core, 3, put("c"));
    core.tick();
    assert!(answered(&mut rx).is_empty());
    assert_eq!(core.fence_waiter_count(), 3);

    core.release_install_fence();
    core.tick();
    assert_eq!(ids(&answered(&mut rx)), vec![1, 2, 3]);
}

/// A task of client connection `connection`.
fn on_connection(connection: u64, id: u64, plan: PhysicalPlan) -> ExecutionTask {
    let connection = crate::control::server::shared::session::ConnectionId::new(connection)
        .expect("non-zero id");
    ExecutionTask::new(Request {
        stream: crate::bridge::envelope::RequestStream::client(1, connection),
        ..request(id, plan)
    })
}

/// A client's list waits. A write of another connection runs past it,
/// and a later write of the list's connection waits. Release keeps the
/// list's connection in order.
#[test]
fn a_waiting_client_list_holds_its_connection_alone() {
    let (mut core, _tx, mut rx, _dir) = make_core();
    core.arm_install_fence(BTreeSet::new());
    let list = MetaOp::ListTenantCollections { tenant_id: 1 };
    core.task_queue
        .push(on_connection(1, 1, PhysicalPlan::Meta(list)));
    core.task_queue.push(on_connection(2, 2, put("c")));
    core.task_queue.push(on_connection(1, 3, put("b")));
    core.tick();
    assert_eq!(ids(&answered(&mut rx)), vec![2]);
    assert_eq!(core.fence_waiter_count(), 2);

    core.release_install_fence();
    core.tick();
    assert_eq!(ids(&answered(&mut rx)), vec![1, 3]);
}

/// A read and a write pipelined on one connection keep their order,
/// though the write touches no fenced key.
#[test]
fn a_pipelined_read_and_write_keep_their_connection_order() {
    let (mut core, _tx, mut rx, _dir) = make_core();
    core.arm_install_fence(keys(&["a"]));
    core.task_queue.push(on_connection(1, 1, get("a")));
    core.task_queue.push(on_connection(1, 2, put("b")));
    core.tick();
    assert!(answered(&mut rx).is_empty());
    assert_eq!(core.fence_waiter_count(), 2);

    core.release_install_fence();
    core.tick();
    assert_eq!(ids(&answered(&mut rx)), vec![1, 2]);
}

/// A checkpoint keeps no client order: it waits for the release, and a
/// later write runs ahead of it.
#[test]
fn a_waiting_checkpoint_holds_no_later_task() {
    let (mut core, _tx, mut rx, _dir) = make_core();
    core.arm_install_fence(BTreeSet::new());
    queue(&mut core, 1, PhysicalPlan::Meta(MetaOp::Checkpoint));
    queue(&mut core, 2, put("c"));
    core.tick();
    assert_eq!(ids(&answered(&mut rx)), vec![2]);
    assert_eq!(core.fence_waiter_count(), 1);

    core.release_install_fence();
    core.tick();
    assert_eq!(ids(&answered(&mut rx)), vec![1]);
}

#[test]
fn cancel_reaches_a_waiter() {
    let (mut core, _tx, mut rx, _dir) = make_core();
    core.arm_install_fence(keys(&["a"]));
    let probe = ExecutionTask::new(request(10, get("a")));
    core.restore_journal_group(
        &probe,
        JournalGroup {
            origin: Lsn::new(1),
            collection: "a".into(),
            apply_key: 1,
            commit_hlc: None,
            change_position: None,
        },
    );
    queue(&mut core, 10, get("a"));
    core.tick();
    assert_eq!(core.fence_waiter_count(), 1);

    core.task_queue.push(ExecutionTask::new(Request {
        priority: Priority::Critical,
        ..request(
            99,
            PhysicalPlan::Meta(MetaOp::Cancel {
                target_request_id: RequestId::new(10),
            }),
        )
    }));
    core.tick();
    assert_eq!(ids(&answered(&mut rx)), vec![99]);
    assert_eq!(core.fence_waiter_count(), 0);
    // The cancelled waiter never runs, so its group is gone.
    assert!(!core.journals_write_set(&probe));

    core.release_install_fence();
    core.tick();
    assert!(answered(&mut rx).is_empty());
}

#[test]
fn an_expired_waiter_answers_that_it_never_started() {
    let (mut core, _tx, mut rx, _dir) = make_core();
    core.arm_install_fence(keys(&["a"]));
    let expired = ExecutionTask::new(Request {
        deadline: Instant::now() - Duration::from_secs(1),
        ..request(5, get("a"))
    });
    assert!(core.hold_fenced(expired).is_none());
    queue(&mut core, 6, get("a"));
    core.tick();

    let resp = rx.try_pop().expect("expiry answer");
    assert_eq!(resp.inner.request_id, RequestId::new(5));
    assert_eq!(resp.inner.status, Status::Error);
    assert_eq!(
        resp.inner.error_code.as_deref(),
        Some(&ErrorCode::ExpiredBeforeExecution)
    );
    assert!(answered(&mut rx).is_empty());
    // The live waiter still waits.
    assert_eq!(core.fence_waiter_count(), 1);
}

#[test]
fn a_fail_stop_refuses_every_waiter() {
    let (mut core, _tx, mut rx, _dir) = make_core();
    core.arm_install_fence(keys(&["a"]));
    queue(&mut core, 7, get("a"));
    core.tick();
    assert_eq!(core.fence_waiter_count(), 1);

    core.fail_stop_core(
        FailStopCause::RollbackFailed,
        "undo entry 0: restore failed",
    );
    assert_eq!(core.tick(), 1);
    let resp = rx.try_pop().expect("refusal");
    assert_eq!(resp.inner.request_id, RequestId::new(7));
    assert!(matches!(
        resp.inner.error_code.as_deref(),
        Some(ErrorCode::CoreFailStopped { .. })
    ));
    assert_eq!(core.fence_waiter_count(), 0);
}

/// A heartbeat never publishes a watermark past an install whose events
/// are held, and publishes the full watermark once the fence releases.
#[test]
fn a_heartbeat_stays_below_an_install_that_holds_events() {
    let (mut core, _tx, _rx, _dir) = make_core();
    let (mut producers, mut consumers) = crate::event::bus::create_event_bus_with_capacity(1, 64);
    core.set_event_producer(producers.pop().expect("producer"));
    let mut events = consumers.pop().expect("consumer");
    core.advance_watermark(Lsn::new(100));
    core.floors
        .applied_prefix
        .observe_outcome_floor(Lsn::new(100));

    core.emit_heartbeat();
    assert_eq!(events.try_recv().expect("heartbeat").lsn, Lsn::new(100));

    core.arm_install_fence(keys(&["a"]));
    core.hold_event_floor(60);
    core.hold_event_floor(80);
    core.emit_heartbeat();
    assert_eq!(
        events.try_recv().expect("heartbeat").lsn,
        Lsn::new(59),
        "the lowest held LSN caps the heartbeat"
    );

    core.release_install_fence();
    core.emit_heartbeat();
    assert_eq!(events.try_recv().expect("heartbeat").lsn, Lsn::new(100));
}

#[test]
fn heartbeat_is_clamped_to_outcome_floor_and_write_event_uses_task_wal_lsn() {
    let (mut core, _tx, _rx, _dir) = make_core();
    let (mut producers, mut consumers) = crate::event::bus::create_event_bus_with_capacity(1, 64);
    core.set_event_producer(producers.pop().expect("producer"));
    let mut events = consumers.pop().expect("consumer");

    core.advance_watermark(Lsn::new(100));
    core.floors
        .applied_prefix
        .observe_outcome_floor(Lsn::new(40));
    assert_eq!(core.heartbeat_lsn(), Lsn::new(40));
    core.emit_heartbeat();
    assert_eq!(events.try_recv().expect("heartbeat").lsn, Lsn::new(40));

    let task = crate::data::executor::core_loop::tests::wal_task(15);
    core.emit_event_with_row_id(
        &task,
        "orders",
        crate::event::WriteOp::Insert,
        crate::event::types::RowId::row(nodedb_types::RowIdentity::from_user_key("r1")),
        Some(b"body"),
        None,
    );
    let write_event = events.try_recv().expect("write event");
    assert_eq!(
        write_event.lsn,
        Lsn::new(40),
        "a write event sent after a heartbeat is not below it"
    );
    assert_eq!(
        write_event.record.map(|record| record.lsn),
        Some(Lsn::new(15))
    );
}

#[test]
fn an_idle_core_heartbeat_follows_the_node_outcome_floor() {
    let (mut core, _tx, _rx, _dir) = make_core();
    let (mut producers, mut consumers) = crate::event::bus::create_event_bus_with_capacity(1, 64);
    core.set_event_producer(producers.pop().expect("producer"));
    let mut events = consumers.pop().expect("consumer");

    core.advance_watermark(Lsn::new(100));
    core.floors
        .applied_prefix
        .observe_outcome_floor(Lsn::new(99));
    let floor = crate::bridge::dispatch::OutcomeFloor::new();
    core.set_outcome_floor_source(std::sync::Arc::clone(&floor));

    let window = floor.open_dispatched(Lsn::new(100));
    assert_eq!(core.heartbeat_lsn(), Lsn::new(99));
    window.settle();
    assert_eq!(floor.floor(), Lsn::new(100));

    core.emit_heartbeat();
    assert_eq!(
        events.try_recv().expect("heartbeat").lsn,
        Lsn::new(100),
        "the last write's outcome lets the heartbeat reach it with no new request"
    );
}

#[test]
fn a_write_event_applied_out_of_lsn_order_is_not_below_an_earlier_event() {
    let (mut core, _tx, _rx, _dir) = make_core();
    let (mut producers, mut consumers) = crate::event::bus::create_event_bus_with_capacity(1, 64);
    core.set_event_producer(producers.pop().expect("producer"));
    let mut events = consumers.pop().expect("consumer");

    for (lsn, key) in [(20, "r20"), (15, "r15")] {
        let task = crate::data::executor::core_loop::tests::wal_task(lsn);
        core.emit_event_with_row_id(
            &task,
            "orders",
            crate::event::WriteOp::Insert,
            crate::event::types::RowId::row(nodedb_types::RowIdentity::from_user_key(key)),
            Some(b"body"),
            None,
        );
    }
    let first = events.try_recv().expect("first event");
    let second = events.try_recv().expect("second event");
    assert_eq!(first.lsn, Lsn::new(20));
    assert_eq!(
        second.lsn,
        Lsn::new(20),
        "a stream with LATE_DATA = DROP would drop an event below the partition watermark"
    );
    assert_eq!(
        second.record.map(|record| record.lsn),
        Some(Lsn::new(15)),
        "the record position still names the event's own record"
    );
}

/// The row events of a committed transaction carry the LSN of its record. The
/// watermark can stand above it, over a write with no outcome.
#[test]
fn a_committed_transactions_row_event_uses_the_lsn_of_its_record() {
    let (mut core, _tx, _rx, _dir) = make_core();
    let (mut producers, mut consumers) = crate::event::bus::create_event_bus_with_capacity(1, 64);
    core.set_event_producer(producers.pop().expect("producer"));
    let mut events = consumers.pop().expect("consumer");
    core.advance_watermark(Lsn::new(100));

    let task = crate::data::executor::core_loop::tests::wal_task(15);
    core.emit_deferred_events(
        &task,
        vec![crate::data::executor::core_loop::deferred::DeferredWrite {
            collection: "orders".into(),
            op: crate::event::WriteOp::Insert,
            identity: nodedb_types::RowIdentity::from_user_key("r1"),
            source: crate::event::types::EventSource::Deferred,
            new_value: Some(b"body".to_vec()),
            old_value: None,
            valid_interval: None,
            image_fault: None,
        }],
    );
    assert_eq!(events.try_recv().expect("row event").lsn, Lsn::new(15));
}
