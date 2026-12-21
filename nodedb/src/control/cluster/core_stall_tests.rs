use super::*;

// ---- stall decision --------------------------------------------------

#[test]
fn all_cores_advancing_reports_no_stalls() {
    let previous = vec![10u64, 20, 30];
    let current = vec![11u64, 25, 31];
    assert_eq!(
        detect_stalled_cores(&previous, &current),
        Vec::<usize>::new()
    );
}

#[test]
fn one_frozen_core_is_reported() {
    let previous = vec![10u64, 20, 30];
    let current = vec![11u64, 20, 31]; // core 1 unchanged
    assert_eq!(detect_stalled_cores(&previous, &current), vec![1]);
}

#[test]
fn multiple_frozen_cores_are_all_reported_in_order() {
    let previous = vec![10u64, 20, 30, 40];
    // Cores 1 and 2 advance; 0 and 3 do not.
    let current = vec![10u64, 21, 31, 40];
    assert_eq!(detect_stalled_cores(&previous, &current), vec![0, 3]);
}

#[test]
fn core_recovers_after_being_stalled() {
    // Sampling window 1: core 2 does not advance.
    let s0 = vec![5u64, 5, 5];
    let s1 = vec![6u64, 6, 5];
    assert_eq!(detect_stalled_cores(&s0, &s1), vec![2]);

    // Sampling window 2: core 2 advances again — no longer stalled.
    let s2 = vec![7u64, 7, 6];
    assert_eq!(detect_stalled_cores(&s1, &s2), Vec::<usize>::new());
}

#[test]
fn core_that_has_never_ticked_is_reported() {
    // Core 0 is still at its initial value (0) in both samples: it has
    // never reached the top of its event loop even once. The detector
    // reports it the same way it reports a core that ran and later
    // froze — the counter comparison alone cannot and need not tell
    // the two apart.
    let previous = vec![0u64, 100];
    let current = vec![0u64, 105];
    assert_eq!(detect_stalled_cores(&previous, &current), vec![0]);
}

#[test]
fn stall_signal_cannot_distinguish_long_tick_from_freeze() {
    // KNOWN LIMIT OF THIS SIGNAL, not a bug: a core executing one
    // pathologically long tick() also never reaches the top of its
    // loop during the sampling window, for the same observable reason
    // a truly wedged core does not. `MAX_TASKS_PER_ITERATION` bounds
    // requests per iteration, never the wall-clock time of a single
    // tick(), so nothing in the codebase rules this out.
    //
    // This test does NOT assert the detector can tell the two causes
    // apart — it asserts the opposite: the same (previous, current)
    // pair, which can equally have come from either cause, always
    // produces the same "stalled" verdict. Do not read a passing test
    // here as proof of stall detection; it is proof of the ambiguity.
    let previous = vec![42u64];
    let current = vec![42u64];
    assert_eq!(detect_stalled_cores(&previous, &current), vec![0]);
}

// ---- marker ------------------------------------------------------------

#[test]
fn marker_starts_clear() {
    let marker = CoreStallMarker::default();
    assert!(!marker.is_stalled());
    assert_eq!(marker.report(), None);
}

#[test]
fn marker_reports_which_cores_are_stalled_not_merely_that_some_are() {
    let marker = CoreStallMarker::default();
    marker.set(vec![1, 3]);
    assert!(marker.is_stalled());
    assert_eq!(marker.report(), Some(vec![1, 3]));
}

#[test]
fn marker_clears_back_to_healthy() {
    let marker = CoreStallMarker::default();
    marker.set(vec![2]);
    assert!(marker.is_stalled());

    marker.clear();
    assert!(!marker.is_stalled());
    assert_eq!(marker.report(), None);
}

#[test]
fn marker_replaces_rather_than_accumulates_across_samples() {
    // Unlike `MetadataApplyWedge` / `SequencerHaltMarker` (first writer
    // wins), a stall can recover, so each new sampling
    // window's `set` must replace — not merge with — the previous
    // report.
    let marker = CoreStallMarker::default();
    marker.set(vec![1]);
    marker.set(vec![2, 3]);
    assert_eq!(marker.report(), Some(vec![2, 3]));

    marker.set(Vec::new());
    assert!(!marker.is_stalled());
}

// ---- health rendering ----------------------------------------------------

#[test]
fn http_response_is_503_naming_the_stalled_core() {
    let (code, body) = to_http_response(&[2]);
    assert_eq!(code, axum::http::StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["stalled_cores"], serde_json::json!([2]));
}

#[test]
fn http_response_names_every_stalled_core() {
    let (code, body) = to_http_response(&[1, 4]);
    assert_eq!(code, axum::http::StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["stalled_cores"], serde_json::json!([1, 4]));
}
