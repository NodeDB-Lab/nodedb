use super::*;

fn report(core_id: usize) -> CoreFailStopReport {
    CoreFailStopReport {
        core_id,
        cause: "rollback_failed",
        detail: "undo entry 3 failed".into(),
    }
}

#[test]
fn a_fresh_record_reports_no_stopped_core() {
    let stops = CoreFailStops::default();
    assert!(!stops.is_stopped());
    assert_eq!(stops.stopped_cores(), 0);
}

#[test]
fn the_first_report_wins_and_every_report_is_counted() {
    let stops = CoreFailStops::default();
    stops.record(report(2));
    stops.record(report(5));
    assert_eq!(stops.report().map(|r| r.core_id), Some(2));
    assert_eq!(stops.stopped_cores(), 2);
}

#[test]
fn the_gauge_counts_stopped_cores() {
    let stops = CoreFailStops::default();
    stops.record(report(1));
    let mut out = String::new();
    stops.write_prometheus(&mut out);
    assert!(
        out.contains("nodedb_data_plane_core_fail_stopped 1"),
        "{out}"
    );
}

#[test]
fn the_readiness_body_names_the_core_and_cause() {
    let (status, body) = to_http_response(&report(4), 1);
    assert_eq!(status, axum::http::StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["core_id"], serde_json::json!(4));
    assert_eq!(body["cause"], serde_json::json!("rollback_failed"));
}
