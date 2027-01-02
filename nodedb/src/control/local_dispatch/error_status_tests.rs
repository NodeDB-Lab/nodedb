use super::*;
use crate::bridge::envelope::Payload;
use crate::types::{Lsn, RequestId};

fn refusal(code: ErrorCode) -> Response {
    Response {
        request_id: RequestId::new(9),
        status: Status::Error,
        attempt: 1,
        partial: false,
        payload: Payload::empty(),
        watermark_lsn: Lsn::ZERO,
        error_code: Some(Box::new(code)),
        stage_vote: None,
        read_vshards: crate::types::ReadShards::new(),
        write_set: Vec::new(),
        read_surrogates: None,
    }
}

#[test]
fn a_shard_refusing_an_expired_task_reports_the_deadline() {
    // The other half of the race — the Control-Plane timer — raises this
    // same variant, so a client sees one SQLSTATE either way.
    match reject_data_plane_error(&refusal(ErrorCode::DeadlineExceeded)) {
        Err(crate::Error::DeadlineExceeded { request_id }) => {
            assert_eq!(request_id, RequestId::new(9));
        }
        other => panic!("expected the deadline variant, got {other:?}"),
    }
}

/// A task that expired before it started reports the same deadline.
#[test]
fn a_task_that_never_started_reports_the_deadline() {
    match reject_data_plane_error(&refusal(ErrorCode::ExpiredBeforeExecution)) {
        Err(crate::Error::DeadlineExceeded { request_id }) => {
            assert_eq!(request_id, RequestId::new(9));
        }
        other => panic!("expected the deadline variant, got {other:?}"),
    }
}

#[test]
fn every_other_verdict_keeps_its_data_plane_code() {
    match reject_data_plane_error(&refusal(ErrorCode::DivisionByZero)) {
        Err(crate::Error::DataPlane(ErrorCode::DivisionByZero)) => {}
        other => panic!("expected the shard's own code, got {other:?}"),
    }
}

#[test]
fn a_shard_holding_no_slice_is_not_an_error() {
    assert!(reject_data_plane_error(&refusal(ErrorCode::NotFound)).is_ok());
}
