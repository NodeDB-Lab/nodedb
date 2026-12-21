use super::*;

#[test]
fn an_ingest_refusal_keeps_its_class_and_its_message() {
    let error = Error::from(ValidTimeWriteError::NotATime {
        collection: "c".into(),
        column: "_ts_valid_from".into(),
        found: "string".into(),
    });
    assert!(
        matches!(&error, Error::DatatypeMismatch { detail } if detail.contains("_ts_valid_from")),
        "{error:?}"
    );
    let error = Error::from(ValidTimeWriteError::SystemColumn {
        collection: "c".into(),
    });
    assert!(matches!(error, Error::BadRequest { .. }), "{error:?}");
}

#[test]
fn an_empty_interval_is_a_data_exception() {
    let error = Error::from(EmptyValidTime {
        from_ms: 5,
        until_ms: 5,
    });
    assert!(matches!(error, Error::DataException { .. }), "{error:?}");
}

#[test]
fn a_missing_row_interval_is_a_plan_error() {
    let error = Error::from(ValidTimeRowMissing {
        index: 2,
        carried: 1,
    });
    assert!(matches!(error, Error::PlanError { .. }), "{error:?}");
}
