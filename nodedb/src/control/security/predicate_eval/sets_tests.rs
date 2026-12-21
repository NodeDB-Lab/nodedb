use super::*;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, DatabaseSet, Role};
use crate::types::TenantId;
use nodedb_types::id::DatabaseId;

fn auth() -> AuthContext {
    let identity = AuthenticatedIdentity::new_regular(
        42,
        "alice",
        TenantId::new(1),
        AuthMethod::ScramSha256,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
    );
    AuthContext::from_identity(&identity, "s_test".into())
}

/// A session set that holds the constant admits every row; one that
/// does not denies every row.
#[test]
fn session_set_contains_constant_is_decided_at_plan_time() {
    let auth = auth();
    let held = substitute_contains(
        &PredicateValue::AuthRef("roles".into()),
        &PredicateValue::Literal(serde_json::json!("readwrite")),
        &auth,
    )
    .expect("resolves");
    assert_eq!(held[0].op, FilterOp::MatchAll);

    let missing = substitute_contains(
        &PredicateValue::AuthRef("roles".into()),
        &PredicateValue::Literal(serde_json::json!("admin")),
        &auth,
    )
    .expect("resolves");
    assert_eq!(missing[0].op, FilterOp::IsNotNull);
    assert_eq!(missing[0].field, "__rls_deny__");
}

/// A session scalar where a set is required denies.
#[test]
fn session_scalar_as_set_denies() {
    let auth = auth();
    assert!(
        substitute_contains(
            &PredicateValue::AuthRef("username".into()),
            &PredicateValue::Literal(serde_json::json!("alice")),
            &auth,
        )
        .is_none()
    );
}

/// A constant on the set side has no filter form and denies.
#[test]
fn constant_set_denies() {
    let auth = auth();
    assert!(
        substitute_contains(
            &PredicateValue::Literal(serde_json::json!(["a"])),
            &PredicateValue::Field("tags".into()),
            &auth,
        )
        .is_none()
    );
    assert!(
        substitute_intersects(
            &PredicateValue::Literal(serde_json::json!(["a"])),
            &PredicateValue::Field("tags".into()),
            &auth,
        )
        .is_none()
    );
}

/// `doc_field INTERSECTS $auth.groups` lowers to `array_overlap` in
/// either orientation.
#[test]
fn doc_field_intersects_session_set_in_either_orientation() {
    let auth = auth();
    let field = PredicateValue::Field("allowed".into());
    let session = PredicateValue::AuthRef("roles".into());
    for (l, r) in [(&field, &session), (&session, &field)] {
        let filters = substitute_intersects(l, r, &auth).expect("resolves");
        assert_eq!(filters[0].field, "allowed");
        assert_eq!(filters[0].op, FilterOp::ArrayOverlap);
    }
}

/// `$auth.roles CONTAINS col` / `$auth.org_ids CONTAINS col` /
/// `$auth.permissions CONTAINS col` lower to `FilterOp::In` with the
/// resolved session array members; a scalar session field still denies.
#[test]
fn session_set_contains_doc_field_lowers_to_filter_in() {
    let mut auth = auth();
    auth.org_ids = vec!["org_a".into(), "org_b".into()];
    auth.permissions = vec!["scope:read".into(), "scope:write".into()];

    let role_filters = substitute_contains(
        &PredicateValue::AuthRef("roles".into()),
        &PredicateValue::Field("required_role".into()),
        &auth,
    )
    .expect("roles CONTAINS doc_field resolves");
    assert_eq!(role_filters.len(), 1);
    assert_eq!(role_filters[0].field, "required_role");
    assert_eq!(role_filters[0].op, FilterOp::In);
    assert_eq!(
        role_filters[0].value,
        nodedb_types::Value::Array(vec![nodedb_types::Value::String("readwrite".into())])
    );

    let org_filters = substitute_contains(
        &PredicateValue::AuthRef("org_ids".into()),
        &PredicateValue::Field("organization_id".into()),
        &auth,
    )
    .expect("org_ids CONTAINS doc_field resolves");
    assert_eq!(org_filters.len(), 1);
    assert_eq!(org_filters[0].field, "organization_id");
    assert_eq!(org_filters[0].op, FilterOp::In);
    assert_eq!(
        org_filters[0].value,
        nodedb_types::Value::Array(vec![
            nodedb_types::Value::String("org_a".into()),
            nodedb_types::Value::String("org_b".into()),
        ])
    );

    let scope_filters = substitute_contains(
        &PredicateValue::AuthRef("permissions".into()),
        &PredicateValue::Field("required_scope".into()),
        &auth,
    )
    .expect("permissions CONTAINS doc_field resolves");
    assert_eq!(scope_filters.len(), 1);
    assert_eq!(scope_filters[0].field, "required_scope");
    assert_eq!(scope_filters[0].op, FilterOp::In);

    assert!(
        substitute_contains(
            &PredicateValue::AuthRef("username".into()),
            &PredicateValue::Field("owner".into()),
            &auth,
        )
        .is_none()
    );
}
