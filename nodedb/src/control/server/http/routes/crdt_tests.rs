use super::*;
use crate::control::security::audit::AuditEvent;
use crate::control::security::audit::emitter::test_helpers::CapturingEmitter;
use crate::control::security::identity::{AuthMethod, DatabaseSet};
use crate::types::TenantId;

fn regular_identity() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        7,
        "writer",
        TenantId::new(9),
        AuthMethod::ApiKey,
        Vec::new(),
        None,
        DatabaseSet::Some(smallvec::smallvec![crate::types::DatabaseId::DEFAULT]),
    )
}

fn assert_one_audit_denial(audit: &CapturingEmitter) {
    let events = audit.recorded();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].0, AuditEvent::PermissionDenied);
}

#[test]
fn ungranted_regular_identity_is_denied_before_authorized_work_runs() {
    // This endpoint has no read action, so that authorization-matrix cell
    // is N/A.
    let identity = regular_identity();
    let permissions = PermissionStore::new();
    let roles = RoleStore::new();
    let audit = CapturingEmitter::new();
    let mut authorized_work_runs = 0;
    let preflight = preflight_crdt_apply(
        &identity,
        crate::types::DatabaseId::DEFAULT,
        "orders",
        &permissions,
        &roles,
        &audit,
    );

    if preflight.is_ok() {
        authorized_work_runs += 1;
    }

    assert!(preflight.is_err());
    assert_eq!(authorized_work_runs, 0);
    assert_one_audit_denial(&audit);
}

#[test]
fn regular_identity_cannot_write_system_audit_log_even_with_grant() {
    // This endpoint has no read action, so that authorization-matrix cell
    // is N/A.
    let identity = regular_identity();
    let permissions = PermissionStore::new();
    permissions
        .grant(
            "collection:0:9:_system.audit_log",
            "user:writer",
            Permission::Write,
            "admin",
            None,
        )
        .expect("in-memory grant succeeds");
    let roles = RoleStore::new();
    let audit = CapturingEmitter::new();

    assert!(
        preflight_crdt_apply(
            &identity,
            crate::types::DatabaseId::DEFAULT,
            "_system.audit_log",
            &permissions,
            &roles,
            &audit,
        )
        .is_err()
    );
    assert_one_audit_denial(&audit);
}

#[test]
fn tenant_ten_grant_does_not_authorize_tenant_nine_identity() {
    // This endpoint has no read action, so that authorization-matrix cell
    // is N/A.
    let identity = regular_identity();
    let permissions = PermissionStore::new();
    permissions
        .grant(
            "collection:0:10:orders",
            "user:writer",
            Permission::Write,
            "admin",
            None,
        )
        .expect("in-memory grant succeeds");
    let roles = RoleStore::new();
    let audit = CapturingEmitter::new();

    assert!(
        preflight_crdt_apply(
            &identity,
            crate::types::DatabaseId::DEFAULT,
            "orders",
            &permissions,
            &roles,
            &audit,
        )
        .is_err()
    );
    assert_one_audit_denial(&audit);
}

#[test]
fn decoded_delta_limit_is_exact_and_invalid_hex_is_bad_request() {
    let exact = "00".repeat(nodedb_crdt::DEFAULT_MAX_DELTA_BYTES);
    assert_eq!(
        decode_bounded_delta(&exact).expect("exact limit").len(),
        nodedb_crdt::DEFAULT_MAX_DELTA_BYTES
    );

    let oversized = "00".repeat(nodedb_crdt::DEFAULT_MAX_DELTA_BYTES + 1);
    assert!(matches!(
        decode_bounded_delta(&oversized),
        Err(ApiError::HttpStatus(413, _))
    ));
    assert!(matches!(
        decode_bounded_delta("xyz"),
        Err(ApiError::BadRequest(_))
    ));
}
