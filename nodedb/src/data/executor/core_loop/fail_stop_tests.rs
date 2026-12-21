use super::*;
use crate::data::executor::core_loop::tests::make_core_with_dir;

#[test]
fn the_first_cause_wins() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    assert!(!core.fail_stop.is_stopped());

    core.fail_stop_core(FailStopCause::PostInstallFailed, "first");
    core.fail_stop_core(FailStopCause::RollbackFailed, "second");

    assert_eq!(
        core.fail_stop.cause(),
        Some((FailStopCause::PostInstallFailed, "first"))
    );
}

#[test]
fn a_rollback_failure_response_stops_the_core_and_records_the_marker() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let metrics = std::sync::Arc::new(crate::control::metrics::SystemMetrics::new());
    core.set_metrics(std::sync::Arc::clone(&metrics));
    let task = crate::data::executor::core_loop::tests::make_default_task();
    let response = core.response_error(
        &task,
        ErrorCode::RollbackFailed {
            entry_index: 2,
            detail: "restore failed".into(),
            cause: Some(Box::new(ErrorCode::Internal {
                detail: "storage error (sparse): commit".into(),
            })),
        },
    );

    core.fail_stop_on_rollback_failure(&response);

    assert!(core.fail_stop.is_stopped());
    let (cause, detail) = core.fail_stop.cause().expect("stopped");
    assert_eq!(cause, FailStopCause::RollbackFailed);
    assert!(detail.starts_with("undo entry 2: restore failed; cause: Internal"));
    assert_eq!(metrics.core_fail_stops.stopped_cores(), 1);
    assert_eq!(
        metrics.core_fail_stops.report().map(|r| r.cause),
        Some("rollback_failed")
    );
}

#[test]
fn a_response_without_a_rollback_failure_leaves_the_core_serving() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let task = crate::data::executor::core_loop::tests::make_default_task();
    let response = core.response_error(&task, ErrorCode::ConflictRetry);

    core.fail_stop_on_rollback_failure(&response);

    assert!(!core.fail_stop.is_stopped());
}
