use super::*;
use crate::bridge::dispatch::test_requests::make_request_for_db;

#[test]
fn a_fresh_dispatcher_accepts_work_and_reports_it_pending() {
    let (mut dispatcher, _data_sides) = Dispatcher::new(2, 64);
    assert!(!dispatcher.is_data_plane_draining());
    assert!(dispatcher.data_plane_pending().is_empty());

    dispatcher
        .dispatch(make_request_for_db(0, 0, 1))
        .expect("a running dispatcher accepts work");
    let pending = dispatcher.data_plane_pending();
    assert_eq!(pending.len(), 1, "one core holds the request");
    assert_eq!(pending[0].outstanding, 1);
}

#[test]
fn work_arriving_after_the_gate_closes_is_refused_not_dropped() {
    let (mut dispatcher, _data_sides) = Dispatcher::new(2, 64);
    dispatcher.begin_data_plane_drain();

    let err = dispatcher
        .dispatch(make_request_for_db(0, 0, 1))
        .expect_err("a draining dispatcher must refuse new work");
    assert!(
        matches!(err, crate::Error::Dispatch { .. }),
        "refusal is a dispatch error the caller can answer with: {err}"
    );
    assert!(
        dispatcher.data_plane_pending().is_empty(),
        "a refused request must not be counted as in-flight work"
    );
}

#[test]
fn direct_core_dispatch_is_refused_after_the_gate_closes() {
    let (mut dispatcher, _data_sides) = Dispatcher::new(2, 64);
    dispatcher.begin_data_plane_drain();

    let err = dispatcher
        .dispatch_to_core(0, make_request_for_db(0, 0, 1))
        .expect_err("the direct-to-core path uses the same gate");
    assert!(matches!(err, crate::Error::Dispatch { .. }));
}

#[test]
fn begin_drain_is_idempotent() {
    let (mut dispatcher, _data_sides) = Dispatcher::new(1, 64);
    dispatcher.begin_data_plane_drain();
    dispatcher.begin_data_plane_drain();
    assert!(dispatcher.is_data_plane_draining());
    assert!(
        dispatcher.dispatch(make_request_for_db(0, 0, 1)).is_err(),
        "a second drain start changes nothing"
    );
}

#[test]
fn abandoned_work_is_answered_and_cleared() {
    let (mut dispatcher, _data_sides) = Dispatcher::new(1, 64);
    dispatcher
        .dispatch(make_request_for_db(0, 0, 7))
        .expect("accept before the drain");
    dispatcher.begin_data_plane_drain();

    let abandoned = dispatcher.abandon_data_plane_work();
    assert_eq!(abandoned.len(), 1);
    assert_eq!(abandoned[0].request_id, RequestId::new(7));
    assert_eq!(abandoned[0].status, Status::Error);
    assert!(
        dispatcher.data_plane_pending().is_empty(),
        "abandoning clears the pending set so a second pass answers nothing"
    );
    assert!(dispatcher.abandon_data_plane_work().is_empty());
}
