use super::*;

fn claims_with_permissions(permissions: serde_json::Value) -> JwtClaims {
    let mut extra = std::collections::HashMap::new();
    extra.insert("permissions".to_owned(), permissions);
    JwtClaims {
        sub: "alice".into(),
        tenant_id: 1,
        roles: Vec::new(),
        exp: 9_999_999_999,
        nbf: 0,
        iat: 1,
        iss: "https://idp.example.com".into(),
        aud: vec!["nodedb".into()],
        user_id: 7,
        jti: None,
        sid: None,
        token_use: None,
        is_superuser: false,
        extra,
    }
}

fn store_with(scope: &str) -> ScopeStore {
    let store = ScopeStore::new();
    store
        .define(
            scope,
            vec![("read".into(), "user_profiles".into())],
            Vec::new(),
            "admin",
        )
        .expect("defining a scope in an in-memory store cannot fail");
    store
}

#[test]
fn undefined_scope_is_rejected_when_enforcement_is_on() {
    let claims = claims_with_permissions(serde_json::json!(["profile:read", "orders:write"]));
    let err = enforce_declared_scopes(true, &store_with("profile:read"), &claims, TenantId::new(1))
        .expect_err("a scope the server never defined must be refused");
    assert!(err.to_string().contains("orders:write"));
}

#[test]
fn declared_scopes_pass_when_all_are_defined() {
    let claims = claims_with_permissions(serde_json::json!(["profile:read"]));
    assert!(
        enforce_declared_scopes(true, &store_with("profile:read"), &claims, TenantId::new(1))
            .is_ok()
    );
}

#[test]
fn enforcement_off_accepts_undefined_scopes() {
    let claims = claims_with_permissions(serde_json::json!(["orders:write"]));
    assert!(
        enforce_declared_scopes(
            false,
            &store_with("profile:read"),
            &claims,
            TenantId::new(1)
        )
        .is_ok()
    );
}

#[test]
fn non_string_scope_entry_is_rejected() {
    let claims = claims_with_permissions(serde_json::json!([42]));
    assert!(
        enforce_declared_scopes(true, &store_with("profile:read"), &claims, TenantId::new(1))
            .is_err()
    );
}
