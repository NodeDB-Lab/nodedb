use nodedb_mem::EngineId;

use super::super::fixtures::{make_core, make_governor_at, push_request};
use crate::data::executor::core_loop::pressure::SPSC_READ_DEPTH_THROTTLED;
use crate::data::executor::task::ExecutionTask;

/// Engine utilization that lands in the governor's Critical band.
const CRITICAL_PERCENT: u8 = 88;
/// Engine utilization that lands in the governor's Emergency band.
const EMERGENCY_PERCENT: u8 = 97;

#[test]
fn throttled_level_limits_the_drain_batch() {
    let (mut core, mut tx, _rx, _dir) = make_core();
    for id in 0..40 {
        push_request(&mut tx, id);
    }
    core.governor = make_governor_at(EngineId::Vector, CRITICAL_PERCENT);

    core.apply_spsc_pressure();
    core.drain_requests();

    assert_eq!(
        core.pending_count(),
        SPSC_READ_DEPTH_THROTTLED,
        "a throttled core drains exactly the throttled depth"
    );
}

#[test]
fn emergency_memory_pressure_throttles_but_keeps_draining() {
    let (mut core, mut tx, _rx, _dir) = make_core();
    for id in 0..40 {
        push_request(&mut tx, id);
    }
    core.governor = make_governor_at(EngineId::Vector, EMERGENCY_PERCENT);

    core.apply_spsc_pressure();
    core.drain_requests();

    assert!(!core.throttle.suspends_reads());
    assert_eq!(
        core.pending_count(),
        SPSC_READ_DEPTH_THROTTLED,
        "Emergency memory pressure must drain throttled batches, not suspend intake"
    );
}

#[test]
fn suspended_response_ring_drains_nothing() {
    let (mut core, mut tx, _rx, _dir) = make_core();
    let req = super::super::fixtures::make_task().request;
    let capacity = core.response_tx.capacity();
    for i in 0..capacity {
        let mut r = core.response_ok(&ExecutionTask::new(req.clone()));
        r.request_id = crate::types::RequestId::new(i as u64);
        let _ = core
            .response_tx
            .try_push(crate::bridge::dispatch::BridgeResponse { inner: r });
    }
    push_request(&mut tx, 1);

    core.apply_spsc_pressure();
    core.drain_requests();

    assert!(core.throttle.suspends_reads());
    assert_eq!(
        core.pending_count(),
        0,
        "a response-ring-suspended core takes in no new requests"
    );
}

#[test]
fn a_calm_core_drains_the_full_batch() {
    let (mut core, mut tx, _rx, _dir) = make_core();
    for id in 0..40 {
        push_request(&mut tx, id);
    }

    core.apply_spsc_pressure();
    core.drain_requests();

    assert_eq!(core.pending_count(), 40);
}
