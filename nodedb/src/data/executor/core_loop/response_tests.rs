use super::super::tests::{make_core_with_dir, make_default_task};
use crate::diag::{LostResponseWrite, data_plane_responses_lost};

/// A response the ring accepts reaches the Control Plane unchanged and
/// records nothing.
#[test]
fn a_deliverable_response_is_handed_over_and_reports_nothing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req_tx, mut resp_rx) = make_core_with_dir(dir.path());
    let task = make_default_task();
    let response = core.response_ok(&task);
    let before = data_plane_responses_lost();

    core.send_response(response, LostResponseWrite::Committed);

    let delivered = resp_rx.try_pop().expect("response delivered");
    assert_eq!(delivered.inner.request_id, task.request_id());
    assert_eq!(data_plane_responses_lost(), before);
}

/// The drop is unavoidable once the ring is full, but must never be
/// silent — a swallowed response leaves a committed write untraceable.
#[test]
fn a_refused_response_is_counted_rather_than_swallowed() {
    let dir = tempfile::tempdir().expect("tempdir");
    // Never drained, so the ring saturates and then refuses.
    let (mut core, _req_tx, _resp_rx) = make_core_with_dir(dir.path());
    let task = make_default_task();
    // Comfortably past the ring's capacity, so the last push below is
    // guaranteed to be refused regardless of the configured depth.
    for _ in 0..256 {
        let filler = core.response_ok(&task);
        core.send_response(filler, LostResponseWrite::Committed);
    }
    let before = data_plane_responses_lost();

    let overflow = core.response_ok(&task);
    core.send_response(overflow, LostResponseWrite::Committed);

    assert_eq!(
        data_plane_responses_lost(),
        before + 1,
        "a response the ring refused must be reported, not discarded"
    );
}
