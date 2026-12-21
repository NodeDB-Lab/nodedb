use super::*;

#[test]
fn engine_drain_error_is_retryable() {
    let error = StatementSetupError::Engine(crate::Error::RetryableSchemaChanged {
        descriptor: "orders at version 4".into(),
    });
    assert_eq!(error.retryable_descriptor(), Some("orders at version 4"));
}

#[test]
fn engine_non_drain_error_is_not_retryable() {
    let error = StatementSetupError::Engine(crate::Error::Config {
        detail: "lease grant rejected".into(),
    });
    assert!(error.retryable_descriptor().is_none());
}

#[test]
fn protocol_error_is_never_retryable() {
    let error = StatementSetupError::protocol("ERROR", "42501", "permission denied");
    assert!(error.retryable_descriptor().is_none());
}
