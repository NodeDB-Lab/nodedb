use nodedb_types::error::ErrorCode as PublicCode;

use super::*;

fn frame(reason: &AbortReason) -> (String, String, u16) {
    let payload = commit_abort_to_native(1, reason)
        .error
        .expect("an aborted commit answers an error frame");
    (payload.code, payload.message, payload.ndb_code)
}

/// A buffered DDL refused at COMMIT keeps the class of its typed error,
/// the same SQLSTATE pgwire renders for it.
#[test]
fn a_ddl_propose_abort_keeps_its_class() {
    let in_use = crate::Error::RoleInUse {
        role: "analyst".into(),
        dependents: crate::control::security::role_assignment::RoleDependents::Users(vec![
            "bob".into(),
        ]),
    };
    let (code, _, ndb_code) = frame(&AbortReason::DdlPropose(in_use));
    assert_eq!(code, "2BP01");
    assert_eq!(ndb_code, PublicCode::DEPENDENT_OBJECTS_EXIST.0);
}

/// A DDL step that failed at COMMIT answers the frame its own DDL
/// error carries: the exact SQLSTATE, code and message.
#[test]
fn a_ddl_error_abort_keeps_its_sqlstate_and_code() {
    let ddl = crate::control::server::shared::ddl::DdlError::new(
        "42710",
        "index 'by_email' already exists",
    );
    let (code, message, ndb_code) = frame(&AbortReason::DdlPropose(crate::Error::from(ddl)));
    assert_eq!(code, "42710");
    assert_eq!(ndb_code, PublicCode::ALREADY_EXISTS.0);
    assert_eq!(message, "index 'by_email' already exists");
}

/// A commit dispatch error keeps its class instead of reading as a
/// serialization failure.
#[test]
fn a_dispatch_abort_keeps_its_class() {
    let missing = crate::Error::CollectionNotFound {
        tenant_id: crate::types::TenantId::new(1),
        collection: "orders".into(),
    };
    let (code, message, ndb_code) = frame(&AbortReason::Dispatch(missing));
    assert_eq!(code, "42P01");
    assert_eq!(ndb_code, PublicCode::COLLECTION_NOT_FOUND.0);
    assert!(
        message.starts_with("transaction commit failed: "),
        "{message}"
    );
}
