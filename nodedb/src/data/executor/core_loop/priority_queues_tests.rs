use super::*;
use crate::data::executor::core_loop::tests::make_request;
use crate::types::RequestId;

fn make_task(priority: Priority) -> ExecutionTask {
    let mut req = make_request(PhysicalPlan::Meta(MetaOp::Compact));
    req.priority = priority;
    ExecutionTask::new(req)
}

/// Feed one cycle's worth of all three tiers; verify drain counts match 8:4:2.
#[test]
fn drain_respects_ratio() {
    let mut q = PriorityQueues::new();
    for _ in 0..8 {
        q.push(make_task(Priority::Critical));
    }
    for _ in 0..4 {
        q.push(make_task(Priority::High));
    }
    for _ in 0..2 {
        q.push(make_task(Priority::Normal));
    }
    let (mut cycle, mut critical, mut high, mut low) = (0usize, 0usize, 0usize, 0usize);
    while let Some(qt) = q.pop_next(&mut cycle) {
        match qt.task.request.priority {
            Priority::Critical => critical += 1,
            Priority::High => high += 1,
            Priority::Normal | Priority::Background => low += 1,
        }
    }
    assert_eq!((critical, high, low), (8, 4, 2));
}

/// Push 100 Critical + 100 Normal; verify all Normal tasks drain (no starvation).
#[test]
fn no_permanent_starvation() {
    let mut q = PriorityQueues::new();
    for _ in 0..100 {
        q.push(make_task(Priority::Critical));
        q.push(make_task(Priority::Normal));
    }
    let (mut cycle, mut normal_drained, mut total) = (0usize, 0usize, 0usize);
    while let Some(qt) = q.pop_next(&mut cycle) {
        total += 1;
        if matches!(
            qt.task.request.priority,
            Priority::Normal | Priority::Background
        ) {
            normal_drained += 1;
        }
    }
    assert_eq!((total, normal_drained), (200, 100));
}

/// Verify empty-tier slot donation: Critical-only tasks drain without stalling.
#[test]
fn empty_tier_slot_donation() {
    let mut q = PriorityQueues::new();
    for _ in 0..16 {
        q.push(make_task(Priority::Critical));
    }
    let (mut cycle, mut drained) = (0usize, 0usize);
    while q.pop_next(&mut cycle).is_some() {
        drained += 1;
    }
    assert_eq!(drained, 16);
}

fn snapshot_task(id: u64) -> ExecutionTask {
    let mut task = make_task(Priority::Normal);
    task.request.request_id = RequestId::new(id);
    task.request.plan = PhysicalPlan::Meta(MetaOp::CreateTenantSnapshot {
        tenant_id: 1,
        cut_watermark: None,
        cut_capture: None,
        arrays: false,
    });
    task
}

fn tagged(priority: Priority, id: u64) -> ExecutionTask {
    let mut task = make_task(priority);
    task.request.request_id = RequestId::new(id);
    task
}

fn drain_ids(q: &mut PriorityQueues) -> Vec<u64> {
    let (mut cycle, mut ids) = (0usize, Vec::new());
    while let Some(qt) = q.pop_next(&mut cycle) {
        ids.push(qt.task.request_id().as_u64());
    }
    ids
}

/// Writes before a tenant snapshot run before it; writes after run after it.
#[test]
fn a_snapshot_is_a_barrier_across_tiers() {
    let mut q = PriorityQueues::new();
    q.push(tagged(Priority::High, 1));
    q.push(tagged(Priority::Normal, 2));
    q.push(snapshot_task(3));
    q.push(tagged(Priority::High, 4));
    q.push(tagged(Priority::Critical, 5));
    q.push(tagged(Priority::Normal, 6));

    let ids = drain_ids(&mut q);
    let at = |id: u64| ids.iter().position(|&x| x == id).expect("drained");
    assert!(
        at(1) < at(3) && at(2) < at(3),
        "earlier writes first: {ids:?}"
    );
    for later in [4, 5, 6] {
        assert!(at(3) < at(later), "later write waits: {ids:?}");
    }
    assert_eq!(ids.len(), 6);
}

/// `pop_front` and `peek_next` honor barriers, and `push_front` stays ahead.
#[test]
fn pop_front_honors_the_barrier_and_push_front_stays_ahead() {
    let mut q = PriorityQueues::new();
    q.push(tagged(Priority::Normal, 1));
    q.push(snapshot_task(2));
    q.push(tagged(Priority::Critical, 3));

    assert_eq!(q.peek_next(0).map(|t| t.request_id().as_u64()), Some(1));
    let first = q.pop_front().expect("the earlier write");
    assert_eq!(first.request_id().as_u64(), 1);
    q.push_front(first);
    let order: Vec<u64> = std::iter::from_fn(|| q.pop_front())
        .map(|t| t.request_id().as_u64())
        .collect();
    assert_eq!(order, [1, 2, 3]);
}

/// A cancelled snapshot releases the tasks behind it.
#[test]
fn a_removed_barrier_releases_later_tasks() {
    let mut q = PriorityQueues::new();
    q.push(snapshot_task(1));
    q.push(tagged(Priority::High, 2));
    let pos = q
        .iter()
        .position(|t| t.request_id().as_u64() == 1)
        .expect("queued");
    q.remove(pos);
    assert_eq!(drain_ids(&mut q), [2]);
}

/// `peek_next(cycle)` matches `pop_next(&mut cycle)` across all 14 slots of
/// the 8:4:2 cycle and after wrapping back to slot 0.
#[test]
fn peek_next_matches_pop_next_across_full_cycle() {
    let mut q = PriorityQueues::new();
    for id in 1..=10 {
        q.push(tagged(Priority::Critical, id));
    }
    for id in 101..=106 {
        q.push(tagged(Priority::High, id));
    }
    for id in 201..=204 {
        q.push(tagged(Priority::Normal, id));
    }

    let expected: [u64; 15] = [
        1, 2, 3, 4, 5, 6, 7, 8, // slots 0..8: Critical
        101, 102, 103, 104, // slots 8..12: High
        201, 202, // slots 12..14: Low
        9,   // slot 14 wraps to Critical
    ];
    let mut cycle = 0usize;
    for want in expected {
        let peeked = q.peek_next(cycle).map(|t| t.request_id().as_u64());
        let popped = q
            .pop_next(&mut cycle)
            .map(|qt| qt.task.request_id().as_u64());
        assert_eq!(peeked, Some(want));
        assert_eq!(popped, Some(want));
    }
}

/// `peek_next` respects snapshot barriers regardless of `cycle` slot preference.
#[test]
fn peek_next_respects_barriers() {
    let mut q = PriorityQueues::new();
    q.push(tagged(Priority::Normal, 1));
    q.push(snapshot_task(2));
    q.push(tagged(Priority::Critical, 3));

    let mut cycle = 0usize;
    for want in [1, 2, 3] {
        // Even at Critical-preferred cycle slots, tasks behind the barrier wait.
        assert_eq!(
            q.peek_next(cycle).map(|t| t.request_id().as_u64()),
            Some(want)
        );
        let popped = q.pop_next(&mut cycle).expect("task");
        assert_eq!(popped.task.request_id().as_u64(), want);
    }
    assert!(q.peek_next(cycle).is_none());
}
