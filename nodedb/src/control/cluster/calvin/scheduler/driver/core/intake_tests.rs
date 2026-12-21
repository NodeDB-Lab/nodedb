use super::*;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use nodedb_cluster::calvin::CalvinCompletionRegistry;
use nodedb_cluster::calvin::types::SchedulerInput;
use nodedb_types::TenantId;
use tokio::sync::mpsc;

use crate::control::cluster::calvin::scheduler::driver::core::test_proposer::lead_data_group;
use crate::control::cluster::calvin::scheduler::driver::core::test_support::{
    build_test_scheduler, build_test_scheduler_with_data_side, fill_tenant_inflight,
    make_sequenced_txn, make_validate_only_txn, release_filler, spawn_scheduler_loop,
    staged_pending, test_coll_vshard,
};
use crate::control::cluster::calvin::scheduler::driver::types::BlockedTxn;
use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;
use crate::types::RequestId;

/// How long a held input must stay unread. Several liveness ticks of the
/// spawned loop fit in it.
const HOLD_WAIT: Duration = Duration::from_millis(300);

/// How long a test waits for the loop to read an input.
const CONSUME_WAIT: Duration = Duration::from_secs(5);

/// Whether the loop reads every input sent on `input_tx` within `wait`.
async fn inputs_consumed_within(input_tx: &mpsc::Sender<SchedulerInput>, wait: Duration) -> bool {
    let drained = async {
        while input_tx.capacity() < input_tx.max_capacity() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(wait, drained).await.is_ok()
}

fn blocked_fixture(epoch: u64) -> BlockedTxn {
    BlockedTxn {
        txn: make_sequenced_txn(epoch, 0),
        keys: BTreeMap::new(),
        // no-determinism: test-only blocked_at timestamp for a fabricated BlockedTxn fixture.
        blocked_at: Instant::now(),
    }
}

/// A backlog of blocked txns alone keeps intake open at the bound: a
/// reservation release they wait on arrives as input.
#[tokio::test]
async fn blocked_only_backlog_at_bound_keeps_intake_open() {
    let (mut scheduler, _dir) = build_test_scheduler(0);
    scheduler.config.max_inflight_backlog = 1;
    scheduler
        .blocked
        .insert(TxnId::new(3, 0), blocked_fixture(3));

    assert_eq!(scheduler.intake_closure(), None);
}

/// A pending txn that fills the backlog bound closes intake.
#[tokio::test]
async fn pending_backlog_at_bound_closes_intake() {
    let (mut scheduler, _dir) = build_test_scheduler(0);
    scheduler.config.max_inflight_backlog = 2;
    let held = TxnId::new(3, 0);
    scheduler
        .pending
        .insert(held, staged_pending(make_sequenced_txn(3, 0), held));
    assert_eq!(scheduler.intake_closure(), None, "below the bound");

    scheduler
        .blocked
        .insert(TxnId::new(4, 0), blocked_fixture(4));
    assert_eq!(
        scheduler.intake_closure(),
        Some(IntakeClosure::BacklogFull),
        "at the bound with a pending txn"
    );
}

/// With a dispatch deferred at capacity, the run loop leaves a new input
/// unread. It reads the input once capacity frees and the deferral drains.
#[tokio::test]
async fn deferred_dispatch_holds_new_input_until_capacity_frees() {
    let registry = CalvinCompletionRegistry::new_detached();
    let (mut scheduler, _dir, mut data_side) =
        build_test_scheduler_with_data_side(test_coll_vshard(), registry);
    lead_data_group(&mut scheduler);
    let shared = Arc::clone(&scheduler.shared);
    let fillers = fill_tenant_inflight(&shared, &mut data_side, TenantId::new(1));
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(make_validate_only_txn(3, 0))));
    assert!(
        scheduler.has_deferred_dispatch(),
        "the stage dispatch defers"
    );
    let metrics = Arc::clone(&scheduler.metrics);

    let running = spawn_scheduler_loop(scheduler);
    running
        .input_tx()
        .send(SchedulerInput::Txn(Box::new(make_validate_only_txn(4, 0))))
        .await
        .expect("the loop's input channel is open");

    let read_while_deferred = inputs_consumed_within(running.input_tx(), HOLD_WAIT).await;
    let gate_closed = metrics.intake_gate_closed.load(Ordering::Relaxed);
    let deferred_closures = metrics.intake_gate_closed_counts
        [intake_closure_reason::DEFERRED_DISPATCH]
        .load(Ordering::Relaxed);

    release_filler(&shared, &mut data_side, fillers[0]);
    let read_after_capacity = inputs_consumed_within(running.input_tx(), CONSUME_WAIT).await;
    running.stop().await;

    assert!(
        !read_while_deferred,
        "the loop must not read input while a dispatch is deferred"
    );
    assert_eq!(gate_closed, 1, "the gate gauge reports closed");
    assert_eq!(deferred_closures, 1, "one closure for a deferred dispatch");
    assert!(
        read_after_capacity,
        "the loop must read the input once the deferral drains"
    );
}

/// With the backlog at the configured bound, the run loop processes no
/// new txn. The backlog lane can read the channel, but it holds a txn
/// unprocessed, so the backlog stays at the bound.
#[tokio::test]
async fn full_backlog_holds_new_input() {
    let registry = CalvinCompletionRegistry::new_detached();
    let (mut scheduler, _dir, _data_side) =
        build_test_scheduler_with_data_side(test_coll_vshard(), registry);
    scheduler.config.max_inflight_backlog = 1;
    let held = TxnId::new(3, 0);
    scheduler
        .pending
        .insert(held, staged_pending(make_validate_only_txn(3, 0), held));
    let metrics = Arc::clone(&scheduler.metrics);

    let running = spawn_scheduler_loop(scheduler);
    running
        .input_tx()
        .send(SchedulerInput::Txn(Box::new(make_validate_only_txn(4, 0))))
        .await
        .expect("the loop's input channel is open");

    tokio::time::sleep(HOLD_WAIT).await;
    running.stop().await;

    assert_eq!(metrics.intake_gate_closed.load(Ordering::Relaxed), 1);
    assert_eq!(metrics.intake_backlog.load(Ordering::Relaxed), 1);
    assert_eq!(
        metrics.intake_gate_closed_counts[intake_closure_reason::BACKLOG_FULL]
            .load(Ordering::Relaxed),
        1
    );
}

/// A halted scheduler closes intake with `ApplyHalted`, and the run loop
/// leaves new input unread.
#[tokio::test]
async fn halted_scheduler_closes_intake_and_reads_no_input() {
    let registry = CalvinCompletionRegistry::new_detached();
    let (mut scheduler, _dir, _data_side) =
        build_test_scheduler_with_data_side(test_coll_vshard(), registry);
    let held = TxnId::new(3, 0);
    let mut pending = staged_pending(make_validate_only_txn(3, 0), held);
    pending.awaiting = Some(RequestId::new(9));
    scheduler.pending.insert(held, pending);
    scheduler.handle_completion(held, RequestId::new(9), None);
    assert_eq!(scheduler.intake_closure(), Some(IntakeClosure::ApplyHalted));
    let metrics = Arc::clone(&scheduler.metrics);

    let running = spawn_scheduler_loop(scheduler);
    running
        .input_tx()
        .send(SchedulerInput::Txn(Box::new(make_validate_only_txn(4, 0))))
        .await
        .expect("the loop's input channel is open");

    let read_while_halted = inputs_consumed_within(running.input_tx(), HOLD_WAIT).await;
    running.stop().await;

    assert!(
        !read_while_halted,
        "the loop must not read input once the scheduler halted"
    );
    assert_eq!(metrics.intake_gate_closed.load(Ordering::Relaxed), 1);
    assert_eq!(
        metrics.intake_gate_closed_counts[intake_closure_reason::APPLY_HALTED]
            .load(Ordering::Relaxed),
        1
    );
}
