use super::*;
use crate::bridge::envelope::{ErrorCode, Payload};
use crate::types::{Lsn, RequestId};

fn refusal(code: Option<ErrorCode>, payload: &[u8]) -> Response {
    Response {
        request_id: RequestId::new(1),
        status: Status::Error,
        attempt: 1,
        partial: false,
        payload: Payload::from_vec(payload.to_vec()),
        watermark_lsn: Lsn::ZERO,
        error_code: code.map(Box::new),
        stage_vote: None,
        read_vshards: crate::types::ReadShards::new(),
        write_set: Vec::new(),
        read_surrogates: None,
    }
}

#[test]
fn a_coded_refusal_keeps_its_code() {
    let code = ErrorCode::Unsupported {
        detail: "not on this engine".into(),
    };
    match payload_or_typed_error(refusal(Some(code.clone()), b"")) {
        Err(crate::Error::DataPlane(kept)) => assert_eq!(kept, code),
        other => panic!("expected the typed refusal, got {other:?}"),
    }
}

#[test]
fn a_refusal_with_no_code_reports_its_payload() {
    match payload_or_typed_error(refusal(None, b"handler detail")) {
        Err(crate::Error::Internal { detail }) => assert_eq!(detail, "handler detail"),
        other => panic!("expected an internal error, got {other:?}"),
    }
}
