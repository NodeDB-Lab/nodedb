use super::*;

#[test]
fn name_resolution_reports_with_or_without_placeholders() {
    for state in [
        sqlstate::UNDEFINED_TABLE,
        sqlstate::UNDEFINED_COLUMN,
        sqlstate::AMBIGUOUS_COLUMN,
        sqlstate::UNDEFINED_FUNCTION,
        sqlstate::GROUPING_ERROR,
        sqlstate::INVALID_COLUMN_REFERENCE,
        sqlstate::WINDOWING_ERROR,
    ] {
        assert!(reported_at_parse(state, false), "{state}");
        assert!(reported_at_parse(state, true), "{state}");
    }
}

#[test]
fn a_value_dependent_error_defers_with_placeholders() {
    for state in [
        sqlstate::SYNTAX_ERROR,
        sqlstate::DATATYPE_MISMATCH,
        sqlstate::FEATURE_NOT_SUPPORTED,
        sqlstate::INVALID_LIMIT_VALUE,
    ] {
        assert!(!reported_at_parse(state, true), "{state}");
    }
    assert!(reported_at_parse(sqlstate::SYNTAX_ERROR, false));
    assert!(reported_at_parse(sqlstate::FEATURE_NOT_SUPPORTED, false));
}

#[test]
fn privilege_data_and_retryable_errors_defer() {
    for state in [
        sqlstate::INSUFFICIENT_PRIVILEGE,
        sqlstate::DIVISION_BY_ZERO,
        sqlstate::NUMERIC_VALUE_OUT_OF_RANGE,
        sqlstate::SERIALIZATION_FAILURE,
    ] {
        assert!(!reported_at_parse(state, false), "{state}");
    }
}

#[test]
fn multi_statement_parse_is_rejected_with_42601() {
    assert!(reject_multi_statement("SELECT 1").is_ok());
    assert!(reject_multi_statement("SELECT 1;").is_ok());
    let err = reject_multi_statement("SELECT 1; UPDATE t SET v = 2")
        .expect_err("multi-statement Parse must fail");
    let pgwire::error::PgWireError::UserError(info) = err else {
        panic!("expected UserError");
    };
    assert_eq!(info.code, sqlstate::SYNTAX_ERROR);
    assert!(info.message.contains("cannot insert multiple commands"));
}
