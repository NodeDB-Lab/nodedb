use super::*;
use crate::bridge::envelope::ErrorCode;

#[test]
fn an_ok_answer_carries_its_payload() {
    let mut response = bare_ok_response(RequestId::new(1));
    response.payload = crate::bridge::envelope::Payload::from_vec(vec![7]);
    assert_eq!(applied_result(&response).expect("ok").payload, vec![7]);
}

#[test]
fn an_error_answer_keeps_its_verdict() {
    let mut response = bare_ok_response(RequestId::new(1));
    response.status = Status::Error;
    response.error_code = Some(Box::new(ErrorCode::OllpRetryRequired));
    assert!(matches!(
        applied_result(&response),
        Err(crate::Error::DataPlane(ErrorCode::OllpRetryRequired))
    ));
}
