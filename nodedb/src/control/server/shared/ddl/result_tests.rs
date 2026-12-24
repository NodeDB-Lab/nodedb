use super::*;

#[test]
fn unambiguous_sqlstates_derive_their_code() {
    assert_eq!(
        code_for_sqlstate(sqlstate::UNDEFINED_TABLE),
        ErrorCode::COLLECTION_NOT_FOUND
    );
    assert_eq!(
        code_for_sqlstate(sqlstate::FEATURE_NOT_SUPPORTED),
        ErrorCode::SQL_NOT_ENABLED
    );
    assert_eq!(code_for_sqlstate("42704"), ErrorCode::UNDEFINED_OBJECT);
    assert_eq!(code_for_sqlstate("42710"), ErrorCode::ALREADY_EXISTS);
    assert_eq!(code_for_sqlstate("55006"), ErrorCode::OBJECT_NOT_READY);
    assert_eq!(code_for_sqlstate("02000"), ErrorCode::NOT_FOUND);
}

/// A statement-class SQLSTATE derives its own code, never `INTERNAL`.
#[test]
fn statement_class_sqlstates_derive_their_code() {
    assert_eq!(
        code_for_sqlstate(sqlstate::DIVISION_BY_ZERO),
        ErrorCode::DIVISION_BY_ZERO
    );
    assert_eq!(
        code_for_sqlstate(sqlstate::INVALID_LIMIT_VALUE),
        ErrorCode::INVALID_LIMIT_VALUE
    );
    assert_eq!(
        code_for_sqlstate(sqlstate::PROGRAM_LIMIT_EXCEEDED),
        ErrorCode::PROGRAM_LIMIT_EXCEEDED
    );
}

/// A raised exception is a client error, never an internal one.
#[test]
fn a_raised_exception_is_a_bad_request() {
    assert_eq!(
        code_for_sqlstate(sqlstate::RAISE_EXCEPTION),
        ErrorCode::BAD_REQUEST
    );
}

/// Transaction-state and dependency SQLSTATEs derive a code whose numeric
/// rendering keeps their class.
#[test]
fn transaction_and_dependency_sqlstates_derive_their_code() {
    assert_eq!(
        code_for_sqlstate(sqlstate::TRANSACTION_ROLLBACK),
        ErrorCode::TRANSACTION_ROLLBACK
    );
    assert_eq!(
        code_for_sqlstate(sqlstate::ACTIVE_SQL_TRANSACTION),
        ErrorCode::ACTIVE_SQL_TRANSACTION
    );
    assert_eq!(
        code_for_sqlstate(sqlstate::INVALID_TRANSACTION_STATE),
        ErrorCode::INVALID_TRANSACTION_STATE
    );
    assert_eq!(
        code_for_sqlstate(sqlstate::NO_ACTIVE_SQL_TRANSACTION),
        ErrorCode::NO_ACTIVE_SQL_TRANSACTION
    );
    assert_eq!(
        code_for_sqlstate(sqlstate::IN_FAILED_SQL_TRANSACTION),
        ErrorCode::IN_FAILED_SQL_TRANSACTION
    );
    assert_eq!(
        code_for_sqlstate(sqlstate::INVALID_SAVEPOINT_SPECIFICATION),
        ErrorCode::INVALID_SAVEPOINT_SPECIFICATION
    );
    assert_eq!(
        code_for_sqlstate(sqlstate::DEPENDENT_OBJECTS_STILL_EXIST),
        ErrorCode::DEPENDENT_OBJECTS_EXIST
    );
}

/// A typed error behind a context prefix keeps its own SQLSTATE and
/// code: a quorum loss during a catalog propose stays retryable.
#[test]
fn an_error_in_context_keeps_its_class() {
    let quorum = crate::Error::GroupQuorumUnavailable {
        group_id: 0,
        voters: vec![1, 2, 3],
        unreachable: vec![2, 3],
    };
    let e = DdlError::from_error_in_context("metadata propose", &quorum);
    assert_eq!(e.sqlstate, sqlstate::LOCK_NOT_AVAILABLE);
    assert_eq!(e.code, ErrorCode::NO_LEADER);
    assert!(e.message.starts_with("metadata propose: "), "{}", e.message);

    // A metadata group with no leader proposed nothing. The client sees
    // the retryable leader class, never an internal error.
    let leaderless = crate::Error::MetadataLeaderUnavailable;
    let e = DdlError::from_error_in_context("metadata propose", &leaderless);
    assert_eq!(e.sqlstate, sqlstate::LOCK_NOT_AVAILABLE);
    assert_eq!(e.code, ErrorCode::NO_LEADER);

    // A superseded DDL changed nothing. The client retries the statement.
    let superseded = crate::Error::MetadataDdlSuperseded { log_index: 9 };
    let e = DdlError::from_error_in_context("metadata propose", &superseded);
    assert_eq!(e.sqlstate, sqlstate::SERIALIZATION_FAILURE);
    assert_eq!(e.code, ErrorCode::WRITE_CONFLICT);

    let denied = crate::Error::RejectedAuthz {
        tenant_id: crate::types::TenantId::new(1),
        resource: "orders".into(),
    };
    let e = DdlError::from_error_in_context("catalog write", &denied);
    assert_eq!(e.sqlstate, sqlstate::INSUFFICIENT_PRIVILEGE);
    assert_eq!(e.code, ErrorCode::AUTHORIZATION_DENIED);
}

/// A typed error with no context keeps its own SQLSTATE and code.
#[test]
fn a_typed_error_keeps_its_class() {
    let missing = crate::Error::CollectionNotFound {
        tenant_id: crate::types::TenantId::new(1),
        collection: "orders".into(),
    };
    let e = DdlError::from_error(&missing);
    assert_eq!(e.sqlstate, sqlstate::UNDEFINED_TABLE);
    assert_eq!(e.code, ErrorCode::COLLECTION_NOT_FOUND);

    let deadline = crate::Error::DeadlineExceeded {
        request_id: crate::types::RequestId::new(1),
    };
    let e = DdlError::from_error(&deadline);
    assert_eq!(e.sqlstate, sqlstate::QUERY_CANCELED.0);
    assert_eq!(e.code, ErrorCode::DEADLINE_EXCEEDED);
}

/// A Data-Plane verdict read off an error response keeps its class: a
/// duplicate key during an index backfill is `23505`.
#[test]
fn a_data_plane_verdict_in_context_keeps_its_class() {
    let duplicate =
        crate::Error::DataPlane(crate::bridge::envelope::ErrorCode::RejectedConstraint {
            constraint: "unique".into(),
            detail: "duplicate key 'a'".into(),
        });
    let e = DdlError::from_error_in_context("index backfill", &duplicate);
    assert_eq!(e.sqlstate, sqlstate::UNIQUE_VIOLATION);
    assert_eq!(e.code, ErrorCode::CONSTRAINT_VIOLATION);
}

/// A peer's typed refusal keeps its class after it crosses the cluster
/// wire back into a `crate::Error`.
#[test]
fn a_peer_refusal_keeps_its_class() {
    let wire = nodedb_cluster::rpc_codec::TypedClusterError::RejectedConstraint {
        collection: "users".into(),
        constraint: "unique".into(),
        detail: "duplicate key 'a'".into(),
    };
    let e = DdlError::from_error_in_context("peer backfill on node 2", &crate::Error::from(wire));
    assert_eq!(e.sqlstate, sqlstate::UNIQUE_VIOLATION);
    assert_eq!(e.code, ErrorCode::CONSTRAINT_VIOLATION);
}

/// A fault with no typed class is `XX000` through the one helper.
#[test]
fn an_untyped_fault_is_internal() {
    let e = DdlError::internal("system clock error");
    assert_eq!(e.sqlstate, sqlstate::INTERNAL_ERROR);
    assert_eq!(e.code, ErrorCode::INTERNAL);
}

/// A context prefix on a built `DdlError` keeps its SQLSTATE and code.
#[test]
fn in_context_keeps_the_class() {
    let e = DdlError::new("42710", "synonym group 'g' already exists")
        .in_context("clone: copying synonym group 'g'");
    assert_eq!(e.sqlstate, "42710");
    assert_eq!(e.code, ErrorCode::ALREADY_EXISTS);
    assert_eq!(
        e.message,
        "clone: copying synonym group 'g': synonym group 'g' already exists"
    );
}

/// A role still in use keeps `2BP01` and the dependent-objects code.
#[test]
fn a_role_in_use_is_a_dependent_objects_error() {
    let in_use = crate::Error::RoleInUse {
        role: "analyst".into(),
        dependents: crate::control::security::role_assignment::RoleDependents::Users(vec![
            "bob".into(),
        ]),
    };
    let e = DdlError::from_error(&in_use);
    assert_eq!(e.sqlstate, sqlstate::DEPENDENT_OBJECTS_STILL_EXIST);
    assert_eq!(e.code, ErrorCode::DEPENDENT_OBJECTS_EXIST);
}

#[test]
fn a_duplicate_database_is_already_exists() {
    assert_eq!(code_for_sqlstate("42P04"), ErrorCode::ALREADY_EXISTS);
}

#[test]
fn unknown_sqlstate_falls_back_to_internal() {
    assert_eq!(code_for_sqlstate("99999"), ErrorCode::INTERNAL);
}

#[test]
fn ddl_error_new_carries_the_derived_code() {
    let e = DdlError::new(sqlstate::UNDEFINED_TABLE, "collection 'x' not found");
    assert_eq!(e.code, ErrorCode::COLLECTION_NOT_FOUND);
    assert_eq!(e.sqlstate, "42P01");
}

/// The ambiguous constructors carry a code the bare-string derivation
/// can never produce, since `0A000` alone also means
/// `SQL_NOT_ENABLED`.
#[test]
fn ambiguous_constructors_carry_their_explicit_code() {
    let e = DdlError::cannot_drop_default_database("cannot drop 'default'");
    assert_eq!(e.sqlstate, "0A000");
    assert_eq!(e.code, ErrorCode::CANNOT_DROP_DEFAULT_DATABASE);
    assert_ne!(e.code, code_for_sqlstate(&e.sqlstate));

    let e = DdlError::cannot_clone_mirror("cannot clone a mirror");
    assert_eq!(e.sqlstate, "0A000");
    assert_eq!(e.code, ErrorCode::CANNOT_CLONE_MIRROR);

    let e = DdlError::move_tenant_snapshot_failed("snapshot failed");
    assert_eq!(e.sqlstate, "XX000");
    assert_eq!(e.code, ErrorCode::MOVE_TENANT_SNAPSHOT_FAILED);
    assert_ne!(e.code, code_for_sqlstate(&e.sqlstate));
}
