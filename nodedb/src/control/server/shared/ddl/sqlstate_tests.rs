use super::*;

/// Only a unique-key refusal is `23505`; every other constraint kind
/// keeps its own class.
#[test]
fn constraint_kinds_map_to_their_own_sqlstate() {
    assert_eq!(constraint_sqlstate("unique"), sqlstate::UNIQUE_VIOLATION);
    assert_eq!(constraint_sqlstate("check"), sqlstate::CHECK_VIOLATION);
    assert_eq!(
        constraint_sqlstate("not_null"),
        sqlstate::NOT_NULL_VIOLATION
    );
    assert_eq!(
        constraint_sqlstate("generated_always"),
        sqlstate::GENERATED_ALWAYS
    );
    assert_eq!(
        constraint_sqlstate("fk_missing"),
        sqlstate::FOREIGN_KEY_VIOLATION
    );
    assert_eq!(
        constraint_sqlstate("rls_policy"),
        sqlstate::INSUFFICIENT_PRIVILEGE
    );
    assert_eq!(
        constraint_sqlstate("crdt_single_document_delta"),
        sqlstate::INTEGRITY_CONSTRAINT_VIOLATION
    );
}

/// A vector of the wrong width is a data exception, not a constraint.
#[test]
fn vector_dimension_mismatch_is_a_data_exception() {
    let code = ErrorCode::DataException {
        detail: nodedb_vector::error::VectorError::DimensionMismatch {
            expected: 3,
            got: 2,
        }
        .to_string(),
    };
    let (_, state, message) = error_code_to_sqlstate(&code);
    assert_eq!(state, sqlstate::DATA_EXCEPTION);
    assert_eq!(message, "vector dimension mismatch: expected 3, got 2");
}

/// A request the Data Plane rejects as malformed is a syntax error, the
/// same SQLSTATE the Control Plane returns for it.
#[test]
fn a_bad_request_from_the_data_plane_is_a_syntax_error() {
    let code = ErrorCode::from(crate::Error::BadRequest {
        detail: "bad text query".into(),
    });
    let (_, state, _) = error_code_to_sqlstate(&code);
    assert_eq!(state, sqlstate::SYNTAX_ERROR);
}
