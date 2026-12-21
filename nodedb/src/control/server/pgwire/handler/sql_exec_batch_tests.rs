use pgwire::api::results::Tag;

use super::*;

fn user_error(severity: &str, code: &str) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        severity.to_owned(),
        code.to_owned(),
        "statement error".to_owned(),
    )))
}

fn insert_tag() -> Response {
    Response::Execution(Tag::new("INSERT").with_oid(0).with_rows(1))
}

fn error_code(result: PgWireResult<Vec<Response>>) -> String {
    match result {
        Err(PgWireError::UserError(info)) => info.code,
        Err(other) => panic!("expected a user error, got {other}"),
        Ok(_) => panic!("expected an error, got responses"),
    }
}

#[test]
fn success_returns_every_response() {
    let answered = answer_after_error(vec![insert_tag(), insert_tag()], Ok(()));
    assert!(matches!(answered.as_deref(), Ok([_, _])));
}

#[test]
fn error_with_no_earlier_response_returns_the_error() {
    let answered = answer_after_error(Vec::new(), Err(user_error("ERROR", "42P01")));
    assert_eq!(error_code(answered), "42P01");
}

#[test]
fn error_after_a_response_follows_that_response() {
    let answered = answer_after_error(vec![insert_tag()], Err(user_error("ERROR", "42P01")));
    let Ok(responses) = answered else {
        panic!("expected the earlier response and the error");
    };
    assert_eq!(responses.len(), 2);
    assert!(matches!(responses[0], Response::Execution(_)));
    let Response::Error(info) = &responses[1] else {
        panic!("the last response must be the error");
    };
    assert_eq!(
        (
            info.severity.as_str(),
            info.code.as_str(),
            info.message.as_str()
        ),
        ("ERROR", "42P01", "statement error")
    );
}

#[test]
fn connection_error_after_a_response_returns_the_error() {
    for (severity, code) in [("FATAL", "28000"), ("ERROR", "57P01"), ("ERROR", "08003")] {
        let answered = answer_after_error(vec![insert_tag()], Err(user_error(severity, code)));
        assert_eq!(error_code(answered), code);
    }
}

#[test]
fn query_canceled_after_a_response_follows_that_response() {
    let answered = answer_after_error(vec![insert_tag()], Err(PgWireError::QueryCanceled));
    let Ok(responses) = answered else {
        panic!("a canceled statement is a statement error");
    };
    let Some(Response::Error(info)) = responses.last() else {
        panic!("the last response must be the error");
    };
    assert_eq!(info.code, "57014");
}
