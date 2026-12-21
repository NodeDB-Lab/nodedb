use super::*;

#[test]
fn error_display_constraint() {
    let e = Error::RejectedConstraint {
        collection: "users".into(),
        constraint: "users_email_unique".into(),
        detail: "duplicate email".into(),
    };
    assert!(e.to_string().contains("constraint violation"));
    assert!(e.to_string().contains("users"));
}

#[test]
fn error_display_deadline() {
    let e = Error::DeadlineExceeded {
        request_id: RequestId::new(42),
    };
    assert!(e.to_string().contains("req:42"));
    assert!(e.to_string().contains("deadline"));
}

#[test]
fn crdt_error_converts() {
    let crdt_err = nodedb_crdt::CrdtError::ConstraintViolation {
        constraint: "test".into(),
        collection: "col".into(),
        detail: "detail".into(),
    };
    let e: Error = crdt_err.into();
    assert!(matches!(e, Error::Crdt(_)));
}

#[test]
fn internal_error_to_nodedb_error() {
    let e = Error::Wal(nodedb_wal::WalError::Sealed);
    let public: nodedb_types::error::NodeDbError = e.into();
    assert!(public.is_storage());
    assert!(public.to_string().contains("NDB-4100"));
}

#[test]
fn constraint_to_nodedb_error() {
    let e = Error::RejectedConstraint {
        collection: "users".into(),
        constraint: "unique_email".into(),
        detail: "dup".into(),
    };
    let public: nodedb_types::error::NodeDbError = e.into();
    assert!(public.is_constraint_violation());
}

#[test]
fn io_error_to_nodedb_error() {
    let e = Error::Io(std::io::Error::new(std::io::ErrorKind::NotFound, "gone"));
    let public: nodedb_types::error::NodeDbError = e.into();
    assert!(public.is_storage());
}
