use super::*;

#[test]
fn response_ok() {
    let resp = Response {
        request_id: RequestId::new(1),
        status: Status::Ok,
        attempt: 1,
        partial: false,
        payload: Payload::from_vec(b"result".to_vec()),
        watermark_lsn: Lsn::new(42),
        error_code: None,
        stage_vote: None,
        read_vshards: crate::types::ReadShards::new(),
        write_set: Vec::new(),
        read_surrogates: None,
    };
    assert_eq!(resp.status, Status::Ok);
    assert_eq!(resp.watermark_lsn, Lsn::new(42));
    assert_eq!(&*resp.payload, b"result");
}

#[test]
fn response_error() {
    let resp = Response {
        request_id: RequestId::new(2),
        status: Status::Error,
        attempt: 1,
        partial: false,
        payload: Payload::empty(),
        watermark_lsn: Lsn::ZERO,
        error_code: Some(Box::new(ErrorCode::DeadlineExceeded)),
        stage_vote: None,
        read_vshards: crate::types::ReadShards::new(),
        write_set: Vec::new(),
        read_surrogates: None,
    };
    assert_eq!(
        resp.error_code.as_deref(),
        Some(&ErrorCode::DeadlineExceeded)
    );
}
