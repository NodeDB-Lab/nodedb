use super::*;

#[test]
fn simple_condition_true() {
    assert!(evaluate_simple_condition("TRUE"));
    assert!(evaluate_simple_condition("1"));
}

#[test]
fn simple_condition_false() {
    assert!(!evaluate_simple_condition("FALSE"));
    assert!(!evaluate_simple_condition("0"));
    assert!(!evaluate_simple_condition("NULL"));
}

#[test]
fn expr_and_unbound_when_follow_3vl() {
    assert!(evaluate_simple_condition("'ord-1' IS NOT NULL"));
    assert!(!evaluate_simple_condition("NEW.total > 100"));
    let row = HashMap::from([("total".into(), nodedb_types::Value::Integer(150))]);
    let bindings = RowBindings::after_insert("orders", row);
    assert!(
        super::super::evaluate_when_condition(
            "NEW.total > 100",
            &bindings,
            &nodedb_crs::CrsContext::builtin_only()
        )
        .unwrap()
    );
}

/// The error of a failed body keeps its class behind the trigger's name. A
/// wrapper that answers a syntax error for every body fails each row here.
#[test]
fn a_wrapped_body_error_keeps_its_class() {
    use nodedb_types::error::{ErrorCode, sqlstate};

    let wrap = |err: crate::Error| match preserve_or_wrap_trigger_error(
        |e| format!("trigger 't' failed: {e}"),
        err,
    ) {
        crate::Error::Ddl(ddl) => *ddl,
        other => panic!("expected a classed error, got {other:?}"),
    };

    let raised = wrap(crate::Error::from(DdlError::new(
        sqlstate::RAISE_EXCEPTION,
        "raised exception: stop",
    )));
    assert_eq!(raised.sqlstate, sqlstate::RAISE_EXCEPTION);
    assert_eq!(raised.code, ErrorCode::BAD_REQUEST);
    assert_eq!(raised.message, "trigger 't' failed: raised exception: stop");

    let malformed = wrap(crate::Error::BadRequest {
        detail: "x".to_owned(),
    });
    assert_eq!(malformed.sqlstate, sqlstate::SYNTAX_ERROR);

    let conflict = wrap(crate::Error::CalvinSerializationConflict);
    assert_eq!(conflict.sqlstate, sqlstate::SERIALIZATION_FAILURE);
    assert_eq!(conflict.code, ErrorCode::WRITE_CONFLICT);
}

/// An authorization refusal passes through without the trigger's name.
#[test]
fn a_refused_authorization_passes_through() {
    let refused = crate::Error::RejectedAuthz {
        tenant_id: TenantId::new(1),
        resource: "collection 'c'".to_owned(),
    };
    let out = preserve_or_wrap_trigger_error(|_| "wrapped".to_owned(), refused);
    assert!(matches!(out, crate::Error::RejectedAuthz { .. }), "{out:?}");
}
