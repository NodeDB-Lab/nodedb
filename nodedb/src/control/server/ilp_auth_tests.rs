use super::*;
use nodedb_types::protocol::{AuthMethod, RequestFields, TextFields};

use crate::control::security::audit::NoopAuditEmitter;
use crate::control::server::shared::authorization::authorize_database;

fn request(op: OpCode, auth: Option<AuthMethod>) -> NativeRequest {
    NativeRequest {
        op,
        seq: 7,
        fields: RequestFields::Text(TextFields {
            auth,
            ..Default::default()
        }),
    }
}

#[test]
fn only_auth_opcode_is_accepted_as_first_request() {
    let auth = AuthMethod::ApiKey {
        token: "not-used".into(),
    };
    assert!(extract_auth_fields(request(OpCode::Auth, Some(auth))).is_ok());
    assert!(matches!(
        extract_auth_fields(request(OpCode::Ping, None)),
        Err(IlpAuthenticationError::AuthRequired)
    ));
    assert!(matches!(
        authenticate_request_fields_missing_auth(),
        Err(IlpAuthenticationError::AuthRequired)
    ));
}

#[test]
fn default_database_prefers_identity_default() {
    let identity = AuthenticatedIdentity::new_regular(
        1,
        "ingest",
        crate::types::TenantId::new(4),
        crate::control::security::identity::AuthMethod::ApiKey,
        Vec::new(),
        Some(DatabaseId::new(8)),
        AuthenticatedIdentity::default_database_set(false),
    );
    assert_eq!(default_database(&identity), DatabaseId::new(8));
    assert!(authorize_database(&identity, DatabaseId::new(8), &NoopAuditEmitter).is_err());
}

fn authenticate_request_fields_missing_auth()
-> Result<nodedb_types::protocol::TextFields, IlpAuthenticationError> {
    let fields = extract_auth_fields(request(OpCode::Auth, None))?;
    fields
        .auth
        .as_ref()
        .ok_or(IlpAuthenticationError::AuthRequired)?;
    Ok(fields)
}

#[test]
fn safe_failures_never_expose_internal_reason() {
    let response = NativeResponse::error(
        0,
        IlpAuthenticationError::DatabaseAccessDenied.response_code(),
        "authentication failed",
    );
    assert_eq!(
        response.error.as_ref().map(|error| error.message.as_str()),
        Some("authentication failed")
    );
    assert_eq!(
        response.error.as_ref().map(|error| error.code.as_str()),
        Some("28000")
    );
    assert_eq!(
        IlpAuthenticationError::DatabaseResolutionFailed.response_code(),
        IlpAuthenticationError::DatabaseAccessDenied.response_code()
    );
}

#[test]
fn certificate_mode_has_explicit_fail_closed_outcome() {
    assert_eq!(
        IlpAuthenticationError::CertificateAuthenticationUnsupported.response_code(),
        "28000"
    );
}

#[test]
fn malformed_or_eof_and_timeout_are_distinct_typed_outcomes() {
    assert_ne!(
        IlpAuthenticationError::MissingAuthFrame,
        IlpAuthenticationError::InvalidAuthFrame
    );
    assert_ne!(
        IlpAuthenticationError::AuthFrameTimeout,
        IlpAuthenticationError::InvalidAuthFrame
    );
    assert_eq!(
        IlpAuthenticationError::AuthFrameTimeout.response_code(),
        "28000"
    );
}
