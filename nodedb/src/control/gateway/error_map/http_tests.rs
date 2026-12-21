use super::super::test_fixtures::{authz, deadline, internal, not_found, not_leader};
use super::*;

#[test]
fn http_not_leader() {
    let (status, _) = GatewayErrorMap::to_http(&not_leader());
    assert_eq!(status, 503);
}

#[test]
fn http_deadline() {
    let (status, _) = GatewayErrorMap::to_http(&deadline());
    assert_eq!(status, 504);
}

#[test]
fn http_not_found() {
    let (status, _) = GatewayErrorMap::to_http(&not_found());
    assert_eq!(status, 404);
}

#[test]
fn http_authz() {
    let (status, _) = GatewayErrorMap::to_http(&authz());
    assert_eq!(status, 403);
}

#[test]
fn http_internal() {
    let (status, _) = GatewayErrorMap::to_http(&internal());
    assert_eq!(status, 500);
}

#[test]
fn http_data_plane_not_found() {
    let err = Error::DataPlane(crate::bridge::envelope::ErrorCode::NotFound);
    assert_eq!(GatewayErrorMap::to_http(&err).0, 404);
}

#[test]
fn http_conflict_retry() {
    let err = Error::ConflictRetry {
        collection: "orders".into(),
        document_id: "o1".into(),
    };
    assert_eq!(GatewayErrorMap::to_http(&err).0, 409);
}

#[test]
fn http_backup_key_mismatch_is_invalid_authorization() {
    assert_eq!(GatewayErrorMap::to_http(&Error::BackupKeyMismatch).0, 401);
}

/// A remote rendering of an error keeps the status of the local one.
#[test]
fn http_backup_key_mismatch_keeps_its_status_across_nodes() {
    use nodedb_types::error::ErrorCode;
    let remote = Error::RemoteTyped {
        code: ErrorCode::BACKUP_KEY_MISMATCH,
        message: "wrong backup KEK".into(),
    };
    assert_eq!(
        GatewayErrorMap::to_http(&remote).0,
        GatewayErrorMap::to_http(&Error::BackupKeyMismatch).0
    );
}

#[test]
fn to_http_remote_typed_is_wired_to_helper() {
    use nodedb_types::error::ErrorCode;
    let err = Error::RemoteTyped {
        code: ErrorCode::AUTHORIZATION_DENIED,
        message: "remote denied write".into(),
    };
    let (status, msg) = GatewayErrorMap::to_http(&err);
    assert_eq!(status, 403);
    assert_eq!(msg, "remote denied write");
}
