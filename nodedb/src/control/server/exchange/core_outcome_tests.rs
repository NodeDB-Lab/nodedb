use super::*;
use crate::bridge::envelope::{ErrorCode, Payload};
use crate::types::{Lsn, RequestId};

fn response(status: Status, payload: &[u8], code: Option<ErrorCode>) -> Response {
    Response {
        request_id: RequestId::new(7),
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

fn answered(payload: &[u8]) -> crate::Result<Response> {
    Ok(response(Status::Ok, payload, None))
}

fn refused(code: ErrorCode) -> crate::Result<Response> {
    Ok(response(Status::Error, &[], Some(code)))
}

fn payloads(merged: &[Response]) -> Vec<Vec<u8>> {
    merged.iter().map(|r| r.payload.as_ref().to_vec()).collect()
}

#[test]
fn every_core_answering_merges_in_core_order() {
    let merged = require_every_core(
        [answered(b"a"), answered(b"b"), answered(b"c")]
            .into_iter()
            .map(classify_core_response),
    )
    .unwrap();
    assert_eq!(
        payloads(&merged),
        vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]
    );
}

#[test]
fn one_failed_core_fails_the_gather_with_its_own_code() {
    let result = require_every_core(
        [
            answered(b"a"),
            refused(ErrorCode::DivisionByZero),
            answered(b"c"),
        ]
        .into_iter()
        .map(classify_core_response),
    );
    match result {
        Err(crate::Error::DataPlane(ErrorCode::DivisionByZero)) => {}
        other => panic!("expected the failed core's own code, got {other:?}"),
    }
}

#[test]
fn a_core_that_never_answered_fails_the_gather() {
    let result = require_every_core(
        [
            answered(b"a"),
            Err(crate::Error::DeadlineExceeded {
                request_id: RequestId::new(3),
            }),
        ]
        .into_iter()
        .map(classify_core_response),
    );
    match result {
        Err(crate::Error::DeadlineExceeded { request_id }) => {
            assert_eq!(request_id, RequestId::new(3));
        }
        other => panic!("expected the deadline, got {other:?}"),
    }
}

#[test]
fn the_first_error_in_core_order_wins() {
    let result = require_every_core(
        [
            refused(ErrorCode::DivisionByZero),
            refused(ErrorCode::DeadlineExceeded),
        ]
        .into_iter()
        .map(classify_core_response),
    );
    assert!(matches!(
        result,
        Err(crate::Error::DataPlane(ErrorCode::DivisionByZero))
    ));
}

#[test]
fn an_empty_answer_stays_distinct_from_a_missing_one() {
    let merged = require_every_core(
        [answered(b""), refused(ErrorCode::NotFound), answered(b"c")]
            .into_iter()
            .map(classify_core_response),
    )
    .unwrap();
    // The empty answer is kept. The `NotFound` core contributes nothing.
    assert_eq!(payloads(&merged), vec![Vec::new(), b"c".to_vec()]);
}

#[test]
fn an_error_status_without_a_code_fails_closed() {
    let result = require_every_core(
        [answered(b"a"), Ok(response(Status::Error, &[], None))]
            .into_iter()
            .map(classify_core_response),
    );
    assert!(matches!(
        result,
        Err(crate::Error::DataPlane(ErrorCode::Internal { .. }))
    ));
}

#[test]
fn vector_index_not_found_on_idle_cores_is_tolerated_when_another_core_answers() {
    let merged = require_every_core(
        [
            answered(b"a"),
            refused(ErrorCode::VectorIndexNotFound {
                collection: "docs".into(),
                column: "emb".into(),
            }),
            answered(b"c"),
        ]
        .into_iter()
        .map(classify_core_response),
    )
    .unwrap();
    assert_eq!(payloads(&merged), vec![b"a".to_vec(), b"c".to_vec()]);
}

#[test]
fn vector_index_not_found_on_all_cores_fails_with_vector_index_not_found() {
    let result = require_every_core(
        [
            refused(ErrorCode::VectorIndexNotFound {
                collection: "docs".into(),
                column: "emb".into(),
            }),
            refused(ErrorCode::VectorIndexNotFound {
                collection: "docs".into(),
                column: "emb".into(),
            }),
        ]
        .into_iter()
        .map(classify_core_response),
    );
    assert!(matches!(
        result,
        Err(crate::Error::DataPlane(
            ErrorCode::VectorIndexNotFound { .. }
        ))
    ));
}
