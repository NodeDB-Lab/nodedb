use super::*;
use crate::bridge::envelope::{Payload, Status};
use crate::types::{Lsn, RequestId};

fn response(payload: Vec<u8>) -> Response {
    Response {
        request_id: RequestId::new(1),
        status: Status::Ok,
        attempt: 1,
        partial: false,
        payload: Payload::from_vec(payload),
        watermark_lsn: Lsn::ZERO,
        error_code: None,
        stage_vote: None,
        read_vshards: crate::types::ReadShards::new(),
        write_set: Vec::new(),
        read_surrogates: None,
    }
}

#[test]
fn a_core_answer_decodes_as_rows() {
    let rows: Vec<CoreRow> = vec![(3, 0, 1, 10), (9, 5, 2, 7)];
    let payload = zerompk::to_msgpack_vec(&rows).unwrap();
    let decoded = core_rows(2, Ok(Some(response(payload)))).unwrap();
    assert_eq!(decoded, Some(rows));
}

#[test]
fn a_refusing_core_fails_the_read() {
    let err = core_rows(3, Ok(None)).unwrap_err();
    assert!(err.to_string().contains("core 3"), "{err}");
}

#[test]
fn an_undecodable_answer_fails_the_read() {
    let err = core_rows(1, Ok(Some(response(vec![0xc1])))).unwrap_err();
    assert!(err.to_string().contains("core 1"), "{err}");
}
