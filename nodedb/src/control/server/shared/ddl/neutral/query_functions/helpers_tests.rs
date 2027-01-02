use super::*;

#[test]
fn value_text_renders_integers_and_booleans_like_pk_identity() {
    assert_eq!(value_text(&Value::Integer(42)).as_deref(), Some("42"));
    assert_eq!(value_text(&Value::Integer(-9)).as_deref(), Some("-9"));
    assert_eq!(value_text(&Value::Bool(true)).as_deref(), Some("true"));
    assert_eq!(value_text(&Value::Bool(false)).as_deref(), Some("false"));
    assert_eq!(value_text(&Value::Null), None);
}

/// The answer of a Data Plane read that returned no payload.
fn empty_answer(code: Option<crate::bridge::envelope::ErrorCode>) -> Response {
    use crate::bridge::envelope::{Payload, Status};
    Response {
        request_id: crate::types::RequestId::new(1),
        status: if code.is_some() {
            Status::Error
        } else {
            Status::Ok
        },
        attempt: 1,
        partial: false,
        payload: Payload::from_vec(Vec::new()),
        watermark_lsn: crate::types::Lsn::ZERO,
        error_code: code.map(Box::new),
        stage_vote: None,
        read_vshards: crate::types::ReadShards::new(),
        write_set: Vec::new(),
        read_surrogates: None,
    }
}

/// A failed read is an error. An absent row is an empty answer.
#[test]
fn an_error_status_is_not_an_empty_answer() {
    use crate::bridge::envelope::ErrorCode;
    assert!(refuse_error_status(empty_answer(Some(ErrorCode::DeadlineExceeded))).is_err());
    assert!(refuse_error_status(empty_answer(Some(ErrorCode::NotFound))).is_ok());
    assert!(refuse_error_status(empty_answer(None)).is_ok());
}
