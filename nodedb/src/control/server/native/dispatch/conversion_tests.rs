use super::*;
use nodedb_types::protocol::ResponseStatus;

/// A native session with a stored, now-expired OIDC token must surface
/// an authentication-shaped error (SQLSTATE `28000`, the same class as
/// "not authenticated") — not an internal error (`XX000`) — so the
/// client can tell a stale token from a server fault and knows to
/// re-authenticate rather than retry as-is.
#[test]
fn session_token_expired_maps_to_authentication_sqlstate() {
    let response = error_to_native(1, &crate::Error::SessionTokenExpired);

    assert_eq!(response.status, ResponseStatus::Error);
    let error = response
        .error
        .expect("error responses must carry a payload");
    assert_eq!(error.code, "28000");
}

/// A shaping error answers the SQLSTATE its code maps to, the one pgwire
/// renders, never a bare internal error.
#[test]
fn a_shaping_error_keeps_its_sqlstate() {
    let shaped = shape_error_to_native(1, &nodedb_types::NodeDbError::division_by_zero());
    let error = shaped.error.expect("error responses carry a payload");
    assert_eq!(error.code, "22012");
    assert_eq!(
        error.ndb_code,
        nodedb_types::error::ErrorCode::DIVISION_BY_ZERO.0
    );
}

/// A typed error behind a context prefix keeps its SQLSTATE and code.
#[test]
fn an_error_in_context_keeps_its_class() {
    let missing = crate::Error::CollectionNotFound {
        tenant_id: crate::types::TenantId::new(1),
        collection: "orders".into(),
    };
    let response = error_to_native_in_context(1, "database catalog lookup failed", &missing);
    let error = response.error.expect("error responses carry a payload");
    assert_eq!(error.code, "42P01");
    assert_eq!(
        error.ndb_code,
        nodedb_types::error::ErrorCode::COLLECTION_NOT_FOUND.0
    );
    assert!(
        error
            .message
            .starts_with("database catalog lookup failed: "),
        "{}",
        error.message
    );
}

/// One statement running out of time answers ONE SQLSTATE, whichever half
/// of the race reported it: the Control-Plane timer, which raises
/// `DeadlineExceeded` directly, or a shard refusing an already-expired
/// task, whose verdict arrives as a Data-Plane code. Rendering the second
/// as `XX000` made the code a client sees depend on machine load.
#[test]
fn both_halves_of_a_deadline_render_one_sqlstate() {
    let from_timer = error_to_native(
        1,
        &crate::Error::DeadlineExceeded {
            request_id: crate::types::RequestId::new(7),
        },
    );
    let from_shard = error_to_native(
        2,
        &crate::Error::DataPlane(crate::bridge::envelope::ErrorCode::DeadlineExceeded),
    );

    for response in [from_timer, from_shard] {
        let error = response.error.expect("error responses carry a payload");
        assert_eq!(error.code, "57014", "{error:?}");
        assert_eq!(
            error.ndb_code,
            nodedb_types::error::ErrorCode::DEADLINE_EXCEEDED.0,
            "{error:?}"
        );
    }
}

/// Every other shard verdict keeps its own SQLSTATE too, from the same
/// protocol-neutral table pgwire reads.
#[test]
fn a_shard_verdict_keeps_its_sqlstate() {
    let response = error_to_native(
        1,
        &crate::Error::DataPlane(crate::bridge::envelope::ErrorCode::DivisionByZero),
    );

    let error = response.error.expect("error responses carry a payload");
    assert_eq!(error.code, "22012");
}

/// A Control-Plane classification must ride the frame as the numeric code,
/// not just as a SQLSTATE: the client rebuilds the typed error from the
/// number, and a zero there collapses every planner / catalog refusal into
/// a generic internal failure.
#[test]
fn control_plane_errors_carry_their_numeric_code() {
    let response = error_to_native(
        1,
        &crate::Error::CollectionNotFound {
            tenant_id: crate::types::TenantId::new(0),
            collection: "missing".to_owned(),
        },
    );

    let error = response
        .error
        .expect("error responses must carry a payload");
    assert_eq!(error.code, "42P01");
    assert_eq!(
        error.ndb_code,
        nodedb_types::error::ErrorCode::COLLECTION_NOT_FOUND.0
    );
}

/// A DDL refusal is authored as a SQLSTATE with no `Error` behind it, so
/// its numeric code comes from the SQLSTATE table. Without it the frame
/// ships `ndb_code == 0` and a `DROP TABLE` naming an absent collection
/// arrives as a generic internal failure while the identical `SELECT`
/// arrives typed.
///
/// Round-trips through actual msgpack bytes and `NodeDbError::from_wire`
/// — proving the code reaches the client, not just that the server set
/// it.
#[test]
fn ddl_refusals_carry_their_numeric_code() {
    let response = ddl_result_to_native(
        1,
        Err(DdlError::new(
            "42P01",
            "collection 'missing' does not exist",
        )),
    );

    let bytes = zerompk::to_msgpack_vec(&response).expect("encode native response");
    let decoded: NativeResponse = zerompk::from_msgpack(&bytes).expect("decode native response");
    let error = decoded.error.expect("error responses must carry a payload");
    assert_eq!(error.code, "42P01");
    assert_eq!(
        error.ndb_code,
        nodedb_types::error::ErrorCode::COLLECTION_NOT_FOUND.0
    );
    assert_eq!(error.message, "collection 'missing' does not exist");

    let client_err = nodedb_types::NodeDbError::from_wire(
        nodedb_types::error::ErrorCode(error.ndb_code),
        error.message,
    );
    assert_eq!(
        client_err.code(),
        nodedb_types::error::ErrorCode::COLLECTION_NOT_FOUND
    );
}

/// A phase failure keeps its own code, and the typed Data-Plane cause
/// rides beside it with its own code, so a client sees both.
#[test]
fn ddl_phase_failure_carries_its_typed_cause() {
    let phase = nodedb_types::NodeDbError::move_tenant_snapshot_failed("7", "dispatch")
        .with_cause(nodedb_types::NodeDbError::division_by_zero());
    let response = ddl_result_to_native(
        1,
        Err(DdlError::move_tenant_snapshot_failed(phase.message()).with_cause_of(&phase)),
    );

    let bytes = zerompk::to_msgpack_vec(&response).expect("encode native response");
    let decoded: NativeResponse = zerompk::from_msgpack(&bytes).expect("decode native response");
    let error = decoded.error.expect("error responses carry a payload");
    assert_eq!(
        error.ndb_code,
        nodedb_types::error::ErrorCode::MOVE_TENANT_SNAPSHOT_FAILED.0
    );
    let cause = error.cause.expect("the typed cause survives the wire");
    assert_eq!(
        cause.to_error().code(),
        nodedb_types::error::ErrorCode::DIVISION_BY_ZERO
    );
}

/// A count-bearing DDL-router status (the `{ ... }` document INSERT) is
/// a DML answer: `(rows_affected, command)` exactly as the dispatch
/// loop's folded tag reports, never a status row with no verb.
#[test]
fn count_bearing_ddl_status_reports_verb_and_count() {
    let response = ddl_result_to_native(
        1,
        Ok(vec![DdlResult::Status {
            command: "INSERT".to_owned(),
            rows_affected: Some(1),
        }]),
    );
    assert_eq!(response.rows_affected, Some(1));
    assert_eq!(response.command.as_deref(), Some("INSERT"));
    assert!(response.rows.is_none());
    assert!(response.columns.is_none());
}

/// `TRUNCATE` carries no count on any protocol: the verb alone.
#[test]
fn count_less_verb_status_reports_verb_only() {
    let response = ddl_result_to_native(
        1,
        Ok(vec![DdlResult::Status {
            command: "TRUNCATE".to_owned(),
            rows_affected: Some(9),
        }]),
    );
    assert_eq!(response.rows_affected, None);
    assert_eq!(response.command.as_deref(), Some("TRUNCATE"));
}

/// A count-less DDL keeps the status row.
#[test]
fn count_less_ddl_status_keeps_the_status_row() {
    let response = ddl_result_to_native(
        1,
        Ok(vec![DdlResult::Status {
            command: "CREATE COLLECTION".to_owned(),
            rows_affected: None,
        }]),
    );
    assert_eq!(response.command, None);
    assert_eq!(
        response.rows,
        Some(vec![vec![Value::String("CREATE COLLECTION".to_owned())]])
    );
}

/// A site that renders a more specific SQLSTATE than the error implies
/// must still take the classification from the error rather than from the
/// SQLSTATE it just chose: `42601` is shared by several conditions, while
/// the error in hand names exactly one.
#[test]
fn a_site_chosen_sqlstate_keeps_the_errors_classification() {
    let response = error_to_native_with_sqlstate(
        1,
        "42601",
        &crate::Error::PlanError {
            detail: "no such column".to_owned(),
        },
    );

    let error = response
        .error
        .expect("error responses must carry a payload");
    assert_eq!(error.code, "42601");
    assert_eq!(
        error.ndb_code,
        nodedb_types::error::ErrorCode::PLAN_ERROR.0,
        "the classification must come from the error, not from the SQLSTATE"
    );
}

/// A variant with no native arm takes the SQLSTATE pgwire renders for it,
/// and keeps its numeric code.
#[test]
fn errors_without_a_native_arm_take_the_pgwire_sqlstate() {
    let response = error_to_native(
        1,
        &crate::Error::PlanError {
            detail: "no such column".to_owned(),
        },
    );

    let error = response
        .error
        .expect("error responses must carry a payload");
    assert_eq!(error.code, nodedb_types::error::sqlstate::SYNTAX_ERROR);
    assert_eq!(
        error.ndb_code,
        nodedb_types::error::ErrorCode::PLAN_ERROR.0,
        "the numeric classification must survive the SQLSTATE rendering"
    );
}

/// A constraint refusal that crossed a node boundary keeps its SQLSTATE.
#[test]
fn a_rejected_constraint_keeps_its_sqlstate() {
    let response = error_to_native(
        1,
        &crate::Error::RejectedConstraint {
            collection: "c".to_owned(),
            constraint: "unique".to_owned(),
            detail: "duplicate key".to_owned(),
        },
    );

    let error = response
        .error
        .expect("error responses must carry a payload");
    assert_eq!(error.code, nodedb_types::error::sqlstate::UNIQUE_VIOLATION);
    assert_eq!(
        error.ndb_code,
        nodedb_types::error::ErrorCode::CONSTRAINT_VIOLATION.0
    );
}
