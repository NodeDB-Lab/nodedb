use super::super::identity::Role;
use super::*;

fn test_identity() -> AuthenticatedIdentity {
    use crate::control::security::identity::DatabaseSet;
    AuthenticatedIdentity::new_regular(
        42,
        "alice",
        TenantId::new(1),
        AuthMethod::ScramSha256,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::Some(smallvec::smallvec![nodedb_types::id::DatabaseId::DEFAULT,]),
    )
}

#[test]
fn from_identity_populates_core_fields() {
    let identity = test_identity();
    let ctx = AuthContext::from_identity(&identity, "s_test_001".into());

    assert_eq!(ctx.id, "42");
    assert_eq!(ctx.username, "alice");
    assert_eq!(ctx.tenant_id, TenantId::new(1));
    assert_eq!(ctx.roles, vec!["readwrite"]);
    assert_eq!(ctx.status, AuthStatus::Active);
    assert!(ctx.email.is_none());
    assert!(ctx.org_id.is_none());
    assert!(ctx.groups.is_empty());
}

#[test]
fn resolve_variable_core_fields() {
    let ctx = AuthContext::from_identity(&test_identity(), "s_test_002".into());

    assert_eq!(ctx.resolve_variable("id"), Some(serde_json::json!("42")));
    assert_eq!(
        ctx.resolve_variable("username"),
        Some(serde_json::json!("alice"))
    );
    assert_eq!(
        ctx.resolve_variable("tenant_id"),
        Some(serde_json::json!(1))
    );
    assert_eq!(
        ctx.resolve_variable("roles"),
        Some(serde_json::json!(["readwrite"]))
    );
    assert_eq!(
        ctx.resolve_variable("status"),
        Some(serde_json::json!("active"))
    );
}

#[test]
fn resolve_variable_metadata() {
    let mut ctx = AuthContext::from_identity(&test_identity(), "s_test_003".into());
    ctx.metadata.insert("plan".into(), "pro".into());

    assert_eq!(
        ctx.resolve_variable("metadata.plan"),
        Some(serde_json::json!("pro"))
    );
    assert_eq!(ctx.resolve_variable("metadata.missing"), None);
}

/// A JWT `metadata` claim carrying a JSON number survives claim parsing
/// as `Value::Integer`, not as a string and not dropped.
#[test]
fn jwt_metadata_claim_carrying_a_number_survives_as_value_integer() {
    let mut extra = HashMap::new();
    extra.insert("metadata".into(), serde_json::json!({"seats": 5}));
    let claims = JwtClaims {
        sub: "alice".into(),
        tenant_id: 1,
        roles: vec!["readwrite".into()],
        exp: 9_999_999_999,
        nbf: 0,
        iat: 0,
        iss: "nodedb-auth".into(),
        aud: vec!["nodedb".into()],
        user_id: 42,
        jti: None,
        sid: None,
        token_use: None,
        is_superuser: false,
        extra,
    };

    let ctx = AuthContext::from_verified_claims(&claims, &test_identity(), "s_num".into());

    assert_eq!(ctx.metadata.get("seats"), Some(&Value::Integer(5)));
}

/// A JWT `metadata` claim carrying a JSON boolean survives claim parsing
/// as `Value::Bool`, not stringified.
#[test]
fn jwt_metadata_claim_carrying_a_boolean_survives_as_value_bool() {
    let mut extra = HashMap::new();
    extra.insert("metadata".into(), serde_json::json!({"beta": true}));
    let claims = JwtClaims {
        sub: "alice".into(),
        tenant_id: 1,
        roles: vec!["readwrite".into()],
        exp: 9_999_999_999,
        nbf: 0,
        iat: 0,
        iss: "nodedb-auth".into(),
        aud: vec!["nodedb".into()],
        user_id: 42,
        jti: None,
        sid: None,
        token_use: None,
        is_superuser: false,
        extra,
    };

    let ctx = AuthContext::from_verified_claims(&claims, &test_identity(), "s_bool".into());

    assert_eq!(ctx.metadata.get("beta"), Some(&Value::Bool(true)));
}

/// A JWT `metadata` claim carrying a JSON string still survives unchanged
/// — no regression from typing the map.
#[test]
fn jwt_metadata_claim_carrying_a_string_survives_unchanged() {
    let mut extra = HashMap::new();
    extra.insert("metadata".into(), serde_json::json!({"plan": "pro"}));
    let claims = JwtClaims {
        sub: "alice".into(),
        tenant_id: 1,
        roles: vec!["readwrite".into()],
        exp: 9_999_999_999,
        nbf: 0,
        iat: 0,
        iss: "nodedb-auth".into(),
        aud: vec!["nodedb".into()],
        user_id: 42,
        jti: None,
        sid: None,
        token_use: None,
        is_superuser: false,
        extra,
    };

    let ctx = AuthContext::from_verified_claims(&claims, &test_identity(), "s_str".into());

    assert_eq!(ctx.metadata.get("plan"), Some(&Value::String("pro".into())));
}

/// A JWT `metadata` claim carrying a nested object or array survives
/// rather than being dropped by the claim parser.
#[test]
fn jwt_metadata_claim_carrying_a_nested_object_or_array_survives() {
    let mut extra = HashMap::new();
    extra.insert(
        "metadata".into(),
        serde_json::json!({
            "limits": {"max_rows": 100},
            "tags": ["a", "b"],
        }),
    );
    let claims = JwtClaims {
        sub: "alice".into(),
        tenant_id: 1,
        roles: vec!["readwrite".into()],
        exp: 9_999_999_999,
        nbf: 0,
        iat: 0,
        iss: "nodedb-auth".into(),
        aud: vec!["nodedb".into()],
        user_id: 42,
        jti: None,
        sid: None,
        token_use: None,
        is_superuser: false,
        extra,
    };

    let ctx = AuthContext::from_verified_claims(&claims, &test_identity(), "s_nested".into());

    match ctx.metadata.get("limits") {
        Some(Value::Object(obj)) => {
            assert_eq!(obj.get("max_rows"), Some(&Value::Integer(100)));
        }
        other => panic!("expected Value::Object for nested claim, got {other:?}"),
    }
    match ctx.metadata.get("tags") {
        Some(Value::Array(arr)) => {
            assert_eq!(
                arr,
                &vec![Value::String("a".into()), Value::String("b".into())]
            );
        }
        other => panic!("expected Value::Array for array claim, got {other:?}"),
    }
}

/// `resolve_variable("metadata.<key>")` returns a typed `serde_json::Value`
/// — a claim number stays a JSON number rather than being flattened to a
/// string, since that would re-drop the typing the parser now preserves.
#[test]
fn resolve_variable_metadata_returns_a_typed_value_not_a_stringified_one() {
    let mut ctx = AuthContext::from_identity(&test_identity(), "s_test_typed".into());
    ctx.metadata.insert("seats".into(), Value::Integer(5));

    let resolved = ctx
        .resolve_variable("metadata.seats")
        .expect("metadata.seats must resolve");
    assert!(
        resolved.is_number(),
        "expected a JSON number, got {resolved:?}"
    );
    assert_eq!(resolved, serde_json::json!(5));
}

#[test]
fn resolve_variable_unknown() {
    let ctx = AuthContext::from_identity(&test_identity(), "s_test_004".into());
    assert_eq!(ctx.resolve_variable("nonexistent"), None);
}

#[test]
fn resolve_variable_database_id_none() {
    // When no database context is stamped, $auth.database_id resolves to
    // None (fail-closed: predicates that require a database_id deny access).
    let ctx = AuthContext::from_identity(&test_identity(), "s_test_db_none".into());
    assert_eq!(ctx.resolve_variable("database_id"), None);
}

#[test]
fn resolve_variable_database_id_some() {
    let mut ctx = AuthContext::from_identity(&test_identity(), "s_test_db_some".into());
    ctx.database_id = Some(nodedb_types::id::DatabaseId::new(42));
    assert_eq!(
        ctx.resolve_variable("database_id"),
        Some(serde_json::json!(42u64))
    );
}

/// Fail-closed: an unassessed request must resolve `$auth.risk_score` to
/// `None` (deny), never to `0` — a fabricated zero would read as "no
/// risk" and open every `$auth.risk_score < threshold` predicate.
#[test]
fn resolve_variable_risk_score_none_is_fail_closed() {
    let ctx = AuthContext::from_identity(&test_identity(), "s_test_risk_none".into());
    assert_eq!(ctx.risk_score, None);
    assert_eq!(ctx.resolve_variable("risk_score"), None);
}

#[test]
fn resolve_variable_risk_score_some() {
    let mut ctx = AuthContext::from_identity(&test_identity(), "s_test_risk_some".into());
    ctx.risk_score = Some(0.35);
    assert_eq!(
        ctx.resolve_variable("risk_score"),
        Some(serde_json::json!(0.35))
    );
}

#[test]
fn check_status_active_ok() {
    let ctx = AuthContext::from_identity(&test_identity(), "s_test_005".into());
    assert!(ctx.check_status().is_ok());
}

#[test]
fn check_status_suspended_err() {
    let mut ctx = AuthContext::from_identity(&test_identity(), "s_test_006".into());
    ctx.status = AuthStatus::Suspended;
    assert!(ctx.check_status().is_err());
}

#[test]
fn check_status_banned_err() {
    let mut ctx = AuthContext::from_identity(&test_identity(), "s_test_007".into());
    ctx.status = AuthStatus::Banned;
    assert!(ctx.check_status().is_err());
}

#[test]
fn allows_write_by_status() {
    let mut ctx = AuthContext::from_identity(&test_identity(), "s_test_008".into());
    assert!(ctx.allows_write()); // Active
    assert!(ctx.check_write().is_ok());
    assert!(AuthStatus::Active.allows_write());

    for non_writable in [
        AuthStatus::ReadOnly,
        AuthStatus::Restricted,
        AuthStatus::Suspended,
        AuthStatus::Banned,
        AuthStatus::PendingVerification,
        AuthStatus::PendingDeletion,
    ] {
        assert!(!non_writable.allows_write());
        ctx.status = non_writable;
        assert!(!ctx.allows_write());
        assert!(ctx.check_write().is_err());
    }

    assert_eq!(
        AuthStatus::ReadOnly.most_restrictive(AuthStatus::Active),
        AuthStatus::ReadOnly
    );
    assert_eq!(
        AuthStatus::Active.most_restrictive(AuthStatus::Restricted),
        AuthStatus::Restricted
    );
    assert_eq!(
        AuthStatus::Restricted.most_restrictive(AuthStatus::Suspended),
        AuthStatus::Suspended
    );
}

#[test]
fn auth_status_display_roundtrip() {
    for status in [
        AuthStatus::Active,
        AuthStatus::Suspended,
        AuthStatus::Banned,
        AuthStatus::Restricted,
        AuthStatus::ReadOnly,
        AuthStatus::PendingVerification,
        AuthStatus::PendingDeletion,
    ] {
        let s = status.to_string();
        let parsed: AuthStatus = s.parse().unwrap();
        assert_eq!(status, parsed);
    }
}

#[test]
fn auth_status_normalizes_case_and_whitespace_and_fails_closed() {
    assert_eq!(
        "  PENDING_VERIFICATION \n".parse::<AuthStatus>().unwrap(),
        AuthStatus::PendingVerification
    );
    assert_eq!(
        " Pending_Deletion ".parse::<AuthStatus>().unwrap(),
        AuthStatus::PendingDeletion
    );
    assert_eq!(
        " ACTIVE ".parse::<AuthStatus>().unwrap(),
        AuthStatus::Active
    );
    assert!("mystery_state".parse::<AuthStatus>().is_err());

    assert_eq!(
        AuthStatus::from_claim_str("mystery_state"),
        AuthStatus::Suspended
    );
    assert_eq!(AuthStatus::from_claim_str(""), AuthStatus::Suspended);
    assert_eq!(
        AuthStatus::from_claim_str("pending_verification"),
        AuthStatus::PendingVerification
    );
    assert_eq!(
        AuthStatus::from_claim_str("pending_deletion"),
        AuthStatus::PendingDeletion
    );

    for active in [
        AuthStatus::Active,
        AuthStatus::ReadOnly,
        AuthStatus::Restricted,
    ] {
        assert!(active.is_active_for_session());
        assert!(!active.is_blocked());
    }
    for blocked in [
        AuthStatus::Suspended,
        AuthStatus::Banned,
        AuthStatus::PendingVerification,
        AuthStatus::PendingDeletion,
    ] {
        assert!(!blocked.is_active_for_session());
        assert!(blocked.is_blocked());
    }
}

#[test]
fn from_verified_claims_never_coerces_invalid_or_pending_status_to_active() {
    let make_claims = |status_val: serde_json::Value| JwtClaims {
        sub: "alice".into(),
        tenant_id: 1,
        roles: vec!["readwrite".into()],
        exp: 9_999_999_999,
        nbf: 0,
        iat: 0,
        iss: "nodedb-auth".into(),
        aud: vec!["nodedb".into()],
        user_id: 42,
        jti: None,
        sid: None,
        token_use: None,
        is_superuser: false,
        extra: HashMap::from([("status".into(), status_val)]),
    };

    assert_eq!(
        AuthContext::from_verified_claims(
            &make_claims(serde_json::json!("pending_verification")),
            &test_identity(),
            "s1".into(),
        )
        .status,
        AuthStatus::PendingVerification
    );
    assert_eq!(
        AuthContext::from_verified_claims(
            &make_claims(serde_json::json!("pending_deletion")),
            &test_identity(),
            "s2".into(),
        )
        .status,
        AuthStatus::PendingDeletion
    );
    for bad in [
        serde_json::json!("unrecognized"),
        serde_json::json!(123),
        serde_json::json!(true),
        serde_json::Value::Null,
        serde_json::json!({"nested": "active"}),
    ] {
        let ctx = AuthContext::from_verified_claims(
            &make_claims(bad.clone()),
            &test_identity(),
            "s_bad".into(),
        );
        assert_eq!(
            ctx.status,
            AuthStatus::Suspended,
            "status {bad:?} must fail closed"
        );
        assert!(ctx.check_status().is_err());
    }
}

#[test]
fn session_id_generation_unique() {
    let id1 = generate_session_id().unwrap();
    let id2 = generate_session_id().unwrap();
    assert_ne!(id1, id2);
    assert!(id1.starts_with("s_"));
}

/// Sanity check that `generate_session_id` uses the CSPRNG helper and
/// carries the `s_` tag. Entropy / leak / enumerability guarantees are
/// tested on the shared helper in `super::random`.
#[test]
fn session_id_uses_shared_csprng_helper_with_s_prefix() {
    let id = generate_session_id().unwrap();
    assert!(id.starts_with("s_"));
    let rest = id.strip_prefix("s_").unwrap();
    assert_eq!(rest.len(), 32, "expected 128-bit (32 hex char) payload");
    assert!(rest.chars().all(|c| c.is_ascii_hexdigit()));
}

#[test]
fn from_verified_jwt_uses_identity_for_authorization_fields() {
    let claims = JwtClaims {
        sub: "claim-user".into(),
        tenant_id: 999,
        roles: vec!["readonly".into()],
        exp: 9_999_999_999,
        nbf: 0,
        iat: 1_700_000_000,
        iss: "provider".into(),
        aud: vec!["nodedb".into()],
        user_id: 7,
        jti: None,
        sid: None,
        token_use: None,
        is_superuser: false,
        extra: HashMap::from([
            ("groups".into(), serde_json::json!(["engineering"])),
            ("metadata".into(), serde_json::json!({"region": "us-west"})),
        ]),
    };
    let mut identity = test_identity();
    identity.user_id = 42;
    identity.username = "provider-user".into();
    identity.tenant_id = TenantId::new(1);
    identity.auth_method = AuthMethod::OidcBearer;
    identity.roles = vec![Role::TenantAdmin];

    let ctx = AuthContext::from_verified_claims(&claims, &identity, "s_jwt_bound".into());

    assert_eq!(ctx.id, "42");
    assert_eq!(ctx.username, "provider-user");
    assert_eq!(ctx.tenant_id, TenantId::new(1));
    assert_eq!(ctx.roles, vec!["tenant_admin"]);
    assert_eq!(ctx.auth_method, AuthMethod::OidcBearer);
    assert_eq!(ctx.groups, vec!["engineering"]);
    assert_eq!(ctx.metadata.get("region"), Some(&"us-west".into()));
}

#[test]
fn from_verified_jwt_uses_distinct_subject_ids_when_identity_id_is_zero() {
    let first_claims = JwtClaims {
        sub: "oidc-subject-alice".into(),
        tenant_id: 999,
        roles: vec!["readonly".into()],
        exp: 9_999_999_999,
        nbf: 0,
        iat: 1_700_000_000,
        iss: "https://issuer.example".into(),
        aud: vec!["nodedb".into()],
        user_id: 0,
        jti: None,
        sid: None,
        token_use: None,
        is_superuser: false,
        extra: HashMap::new(),
    };
    let mut second_claims = first_claims.clone();
    second_claims.sub = "oidc-subject-bob".into();

    let mut identity = test_identity();
    identity.user_id = 0;
    identity.auth_method = AuthMethod::OidcBearer;

    let first = AuthContext::from_verified_claims(&first_claims, &identity, "s_oidc_1".into());
    let second = AuthContext::from_verified_claims(&second_claims, &identity, "s_oidc_2".into());

    assert_eq!(first.id, first_claims.sub);
    assert_eq!(second.id, second_claims.sub);
    assert_ne!(first.id, second.id);
    assert_ne!(first.id, "0");
    assert_eq!(first.tenant_id, identity.tenant_id);
    assert_eq!(first.username, identity.username);
    assert_eq!(first.roles, vec!["readwrite"]);
    assert_eq!(first.auth_method, AuthMethod::OidcBearer);
}

#[test]
fn from_jwt_removes_externally_asserted_superuser_authority() {
    let claims = JwtClaims {
        sub: "alice".into(),
        tenant_id: 1,
        roles: vec!["superuser".into(), "readwrite".into()],
        exp: 9_999_999_999,
        nbf: 0,
        iat: 0,
        iss: "nodedb-auth".into(),
        aud: vec!["nodedb".into()],
        user_id: 42,
        jti: None,
        sid: None,
        token_use: None,
        is_superuser: true,
        extra: HashMap::new(),
    };

    let context =
        AuthContext::from_verified_claims(&claims, &test_identity(), "s_jwt_roles".into());

    assert!(!context.is_superuser());
    assert_eq!(context.roles, vec!["readwrite"]);
}

#[test]
fn from_jwt_populates_extended_fields() {
    let mut extra = HashMap::new();
    extra.insert("email".into(), serde_json::json!("alice@example.com"));
    extra.insert("tenant_key".into(), serde_json::json!("01JTENANT_ACME"));
    extra.insert("org_id".into(), serde_json::json!("org_acme"));
    extra.insert(
        "org_ids".into(),
        serde_json::json!(["org_acme", "org_beta"]),
    );
    extra.insert("groups".into(), serde_json::json!(["engineering", "leads"]));
    extra.insert(
        "permissions".into(),
        serde_json::json!(["profile:read", "data:write"]),
    );
    extra.insert("status".into(), serde_json::json!("active"));
    extra.insert(
        "metadata".into(),
        serde_json::json!({"plan": "enterprise", "region": "us-west"}),
    );

    let claims = JwtClaims {
        sub: "alice".into(),
        tenant_id: 1,
        roles: vec!["readwrite".into()],
        exp: 9_999_999_999,
        nbf: 0,
        iat: 1_700_000_000,
        iss: "nodedb-auth".into(),
        aud: vec!["nodedb".into()],
        user_id: 42,
        jti: None,
        sid: None,
        token_use: None,
        is_superuser: false,
        extra,
    };

    let ctx = AuthContext::from_verified_claims(&claims, &test_identity(), "s_jwt_001".into());

    assert_eq!(ctx.id, "42");
    assert_eq!(ctx.username, "alice");
    assert_eq!(ctx.email, Some("alice@example.com".into()));
    assert_eq!(ctx.tenant_key, Some("01JTENANT_ACME".into()));
    assert_eq!(
        ctx.resolve_variable("tenant_key"),
        Some(serde_json::Value::String("01JTENANT_ACME".into()))
    );
    assert_eq!(ctx.org_id, Some("org_acme".into()));
    assert_eq!(ctx.org_ids, vec!["org_acme", "org_beta"]);
    assert_eq!(ctx.groups, vec!["engineering", "leads"]);
    assert_eq!(ctx.permissions, vec!["profile:read", "data:write"]);
    assert_eq!(ctx.auth_time, Some(1_700_000_000));
    assert_eq!(ctx.metadata.get("plan"), Some(&"enterprise".into()));
    assert_eq!(ctx.metadata.get("region"), Some(&"us-west".into()));
}

#[test]
fn tenant_key_absent_or_empty_resolves_to_none() {
    let ctx = AuthContext::from_identity(&test_identity(), "s_tk_none".into());
    assert!(ctx.tenant_key.is_none());
    assert_eq!(ctx.resolve_variable("tenant_key"), None);

    let mut extra = HashMap::new();
    extra.insert("tenant_key".into(), serde_json::json!(""));
    let claims = JwtClaims {
        sub: "alice".into(),
        tenant_id: 1,
        roles: vec!["readwrite".into()],
        exp: 9_999_999_999,
        nbf: 0,
        iat: 1_700_000_000,
        iss: "nodedb-auth".into(),
        aud: vec!["nodedb".into()],
        user_id: 42,
        jti: None,
        sid: None,
        token_use: None,
        is_superuser: false,
        extra,
    };
    let empty_ctx =
        AuthContext::from_verified_claims(&claims, &test_identity(), "s_tk_empty".into());
    assert!(empty_ctx.tenant_key.is_none());
    assert_eq!(empty_ctx.resolve_variable("tenant_key"), None);
}

#[test]
fn act_impersonated_by_and_scopes_extract_fail_closed_without_elevation() {
    let mut extra = HashMap::new();
    extra.insert("impersonated_by".into(), serde_json::json!("admin_1"));
    extra.insert("act".into(), serde_json::json!({ "sub": "svc_proxy" }));
    extra.insert(
        "scopes".into(),
        serde_json::json!(["docs:read", "docs:write"]),
    );
    let claims = JwtClaims {
        sub: "alice".into(),
        tenant_id: 1,
        roles: vec!["admin".into()],
        exp: 9_999_999_999,
        nbf: 0,
        iat: 1_700_000_000,
        iss: "nodedb-auth".into(),
        aud: vec!["nodedb".into()],
        user_id: 42,
        jti: None,
        sid: None,
        token_use: None,
        is_superuser: true,
        extra,
    };
    let identity = test_identity(); // non-superuser, readwrite
    let ctx = AuthContext::from_verified_claims(&claims, &identity, "s_act".into());
    assert_eq!(ctx.impersonated_by.as_deref(), Some("admin_1"));
    assert_eq!(ctx.act.as_deref(), Some("svc_proxy"));
    assert_eq!(
        ctx.resolve_variable("impersonated_by"),
        Some(serde_json::json!("admin_1"))
    );
    assert_eq!(
        ctx.resolve_variable("act"),
        Some(serde_json::json!("svc_proxy"))
    );
    assert_eq!(
        ctx.resolve_variable("scopes"),
        Some(serde_json::json!(["docs:read", "docs:write"]))
    );
    assert!(!ctx.is_superuser());
    assert_eq!(ctx.roles, vec!["readwrite"]);
    assert!(ctx.jwt_claims.is_some());

    // Malformed non-string impersonated_by and non-object/empty act fail closed.
    let mut bad_extra = HashMap::new();
    bad_extra.insert("impersonated_by".into(), serde_json::json!(123));
    bad_extra.insert("act".into(), serde_json::json!("not-an-object"));
    let bad_claims = JwtClaims {
        extra: bad_extra,
        ..claims
    };
    let bad_ctx = AuthContext::from_verified_claims(&bad_claims, &identity, "s_bad".into());
    assert_eq!(bad_ctx.impersonated_by, None);
    assert_eq!(bad_ctx.act, None);
    assert_eq!(bad_ctx.resolve_variable("impersonated_by"), None);
    assert_eq!(bad_ctx.resolve_variable("act"), None);
}

#[test]
fn resolve_variable_sub_aliases_id() {
    let identity = test_identity();
    let ctx = AuthContext::from_identity(&identity, "s_sub".into());
    assert_eq!(ctx.resolve_variable("sub"), ctx.resolve_variable("id"));
    assert_eq!(
        ctx.resolve_variable("sub"),
        Some(serde_json::json!(identity.user_id.to_string()))
    );
}
