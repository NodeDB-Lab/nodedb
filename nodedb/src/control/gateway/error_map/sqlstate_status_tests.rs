use super::*;

#[test]
fn internal_errors_are_server_faults() {
    assert_eq!(sqlstate_to_http_status(sqlstate::INTERNAL_ERROR), 500);
    assert_eq!(sqlstate_to_http_status(sqlstate::IO_ERROR), 500);
}

#[test]
fn feature_not_supported_is_not_implemented() {
    assert_eq!(
        sqlstate_to_http_status(sqlstate::FEATURE_NOT_SUPPORTED),
        501
    );
}

#[test]
fn conflicts_and_constraints_are_409() {
    for state in [
        sqlstate::UNIQUE_VIOLATION,
        sqlstate::NOT_NULL_VIOLATION,
        sqlstate::CHECK_VIOLATION,
        sqlstate::SERIALIZATION_FAILURE,
        sqlstate::OBJECT_NOT_IN_PREREQUISITE_STATE,
        "42P07",
        "2BP01",
    ] {
        assert_eq!(sqlstate_to_http_status(state), 409, "{state}");
    }
}

#[test]
fn rate_limits_are_429() {
    assert_eq!(sqlstate_to_http_status(sqlstate::TOO_MANY_CONNECTIONS), 429);
}

#[test]
fn client_errors_take_their_class_status() {
    assert_eq!(sqlstate_to_http_status(sqlstate::SYNTAX_ERROR), 400);
    assert_eq!(sqlstate_to_http_status(sqlstate::DATA_EXCEPTION), 400);
    assert_eq!(sqlstate_to_http_status(sqlstate::RAISE_EXCEPTION), 400);
    assert_eq!(
        sqlstate_to_http_status(sqlstate::INSUFFICIENT_PRIVILEGE),
        403
    );
    assert_eq!(
        sqlstate_to_http_status(sqlstate::INVALID_AUTHORIZATION),
        401
    );
    assert_eq!(sqlstate_to_http_status(sqlstate::UNDEFINED_TABLE), 404);
    assert_eq!(sqlstate_to_http_status(sqlstate::INVALID_CATALOG_NAME), 404);
}

#[test]
fn unavailability_is_503_and_a_deadline_is_504() {
    assert_eq!(sqlstate_to_http_status(sqlstate::SERVER_OVERLOAD), 503);
    assert_eq!(sqlstate_to_http_status(sqlstate::LOCK_NOT_AVAILABLE), 503);
    assert_eq!(sqlstate_to_http_status(sqlstate::QUERY_CANCELED.0), 504);
}
