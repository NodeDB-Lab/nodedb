use super::*;
use crate::bridge::envelope::{ErrorCode, Payload, Status};
use crate::types::{Lsn, RequestId};

fn response(status: Status, payload: &[u8], code: Option<ErrorCode>) -> Response {
    Response {
        request_id: RequestId::new(1),
        status,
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
fn an_answering_core_keeps_its_id() {
    let image = core_image(3, Ok(Some(response(Status::Ok, b"img", None))));
    assert_eq!(image.unwrap(), Some((3, b"img".to_vec())));
}

#[test]
fn a_refusing_core_fails_the_capture() {
    let err = core_image(2, Ok(None)).unwrap_err();
    assert!(err.to_string().contains("core 2"), "{err}");
}

#[test]
fn an_empty_image_fails_the_capture() {
    let err = core_image(1, Ok(Some(response(Status::Ok, b"", None)))).unwrap_err();
    assert!(err.to_string().contains("no image"), "{err}");
}

#[test]
fn one_failed_core_fails_every_core() {
    let outcomes = vec![
        core_image(0, Ok(Some(response(Status::Ok, b"a", None)))),
        core_image(1, Ok(None)),
    ];
    assert!(require_every_core(outcomes).is_err());
}
