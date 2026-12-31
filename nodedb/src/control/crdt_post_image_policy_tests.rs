// SPDX-License-Identifier: BUSL-1.1

use std::collections::HashMap;

use super::*;
use crate::control::security::audit::NoopAuditEmitter;
use crate::control::security::identity::{AuthenticatedIdentity, Role};
use crate::control::security::jwks::registry::VerifiedJwtClaims;
use crate::control::security::jwt::JwtClaims;
use crate::control::security::predicate::{CompareOp, PolicyMode, PredicateValue, RlsPredicate};
use crate::control::security::rls::{PolicyType, RlsPolicy};

fn identity(superuser: bool) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_internal_service(
        42,
        "alice",
        TenantId::new(1),
        if superuser {
            vec![Role::Superuser]
        } else {
            vec![Role::ReadWrite]
        },
        superuser,
        None,
        AuthenticatedIdentity::default_database_set(superuser),
    )
}

fn store_with(predicate: Option<RlsPredicate>) -> RlsPolicyStore {
    let store = RlsPolicyStore::new();
    store
        .create_policy(RlsPolicy {
            name: "write_policy".into(),
            collection: "orders".into(),
            display_collection: "orders".into(),
            tenant_id: 1,
            policy_type: PolicyType::Write,
            compiled_predicate: predicate,
            mode: PolicyMode::default(),
            on_deny: Default::default(),
            enabled: true,
            created_by: "admin".into(),
            created_at: 0,
        })
        .expect("create policy");
    store
}

fn preview(post_image: Option<Value>) -> CrdtPreviewResult {
    CrdtPreviewResult {
        post_image_msgpack: zerompk::to_msgpack_vec(&post_image).expect("encode post-image"),
        pre_image_msgpack: vec![0xc0],
        imported_ops: 1,
        trimmed_ops: 0,
        frontier_digest: [7; 32],
    }
}

fn status_predicate() -> RlsPredicate {
    RlsPredicate::Compare {
        field: "status".into(),
        op: CompareOp::Eq,
        value: PredicateValue::Literal(serde_json::json!("active")),
    }
}

#[test]
fn authoritative_matching_post_image_allows_and_mismatch_denies() {
    let store = store_with(Some(status_predicate()));
    let principal = identity(false);
    let audit = NoopAuditEmitter;
    let policy = ExternalCrdtPostImagePolicy::with_auth(
        principal.tenant_id,
        "orders",
        AuthContext::from_identity(&principal, "test".into()),
        PolicyServices {
            rls: &store,
            audit: &audit,
            crs_set: nodedb_crs::CustomCrsSet::empty(),
        },
    );
    assert!(
        policy
            .evaluate(&preview(Some(Value::from(
                serde_json::json!({"status": "active"})
            ))))
            .is_ok()
    );
    assert!(matches!(
        policy.evaluate(&preview(Some(Value::from(
            serde_json::json!({"status": "draft"})
        )))),
        Err(crate::Error::RejectedAuthz { .. })
    ));
}

#[test]
fn malformed_or_oversized_authoritative_post_image_denies() {
    let store = store_with(Some(status_predicate()));
    let principal = identity(false);
    let audit = NoopAuditEmitter;
    let policy = ExternalCrdtPostImagePolicy::with_auth(
        principal.tenant_id,
        "orders",
        AuthContext::from_identity(&principal, "test".into()),
        PolicyServices {
            rls: &store,
            audit: &audit,
            crs_set: nodedb_crs::CustomCrsSet::empty(),
        },
    );
    let malformed = CrdtPreviewResult {
        post_image_msgpack: vec![0x8f],
        pre_image_msgpack: vec![0xc0],
        imported_ops: 1,
        trimmed_ops: 0,
        frontier_digest: [0; 32],
    };
    assert!(matches!(
        policy.evaluate(&malformed),
        Err(crate::Error::RejectedAuthz { .. })
    ));
    let oversized = CrdtPreviewResult {
        post_image_msgpack: vec![0; nodedb_crdt::DEFAULT_MAX_POST_IMAGE_BYTES + 1],
        ..malformed
    };
    assert!(matches!(
        policy.evaluate(&oversized),
        Err(crate::Error::RejectedAuthz { .. })
    ));
}

#[test]
fn absent_post_image_denies_field_policy_but_allows_vacuous_policy() {
    let principal = identity(false);
    let audit = NoopAuditEmitter;
    let constrained = store_with(Some(status_predicate()));
    let constrained_policy = ExternalCrdtPostImagePolicy::with_auth(
        principal.tenant_id,
        "orders",
        AuthContext::from_identity(&principal, "test".into()),
        PolicyServices {
            rls: &constrained,
            audit: &audit,
            crs_set: nodedb_crs::CustomCrsSet::empty(),
        },
    );
    assert!(matches!(
        constrained_policy.evaluate(&preview(None)),
        Err(crate::Error::RejectedAuthz { .. })
    ));

    let vacuous = store_with(None);
    let vacuous_policy = ExternalCrdtPostImagePolicy::with_auth(
        principal.tenant_id,
        "orders",
        AuthContext::from_identity(&principal, "test".into()),
        PolicyServices {
            rls: &vacuous,
            audit: &audit,
            crs_set: nodedb_crs::CustomCrsSet::empty(),
        },
    );
    assert!(vacuous_policy.evaluate(&preview(None)).is_ok());
}

#[test]
fn auth_reference_uses_authenticated_context_and_superuser_bypasses_decode() {
    let store = store_with(Some(RlsPredicate::Compare {
        field: "owner_id".into(),
        op: CompareOp::Eq,
        value: PredicateValue::AuthRef("id".into()),
    }));
    let principal = identity(false);
    let audit = NoopAuditEmitter;
    let policy = ExternalCrdtPostImagePolicy::with_auth(
        principal.tenant_id,
        "orders",
        AuthContext::from_identity(&principal, "test".into()),
        PolicyServices {
            rls: &store,
            audit: &audit,
            crs_set: nodedb_crs::CustomCrsSet::empty(),
        },
    );
    assert!(
        policy
            .evaluate(&preview(Some(Value::from(
                serde_json::json!({"owner_id": "42"})
            ))))
            .is_ok()
    );
    assert!(matches!(
        policy.evaluate(&preview(Some(Value::from(
            serde_json::json!({"owner_id": "7"})
        )))),
        Err(crate::Error::RejectedAuthz { .. })
    ));

    let root = identity(true);
    let root_policy = ExternalCrdtPostImagePolicy::with_auth(
        root.tenant_id,
        "orders",
        AuthContext::from_identity(&root, "test".into()),
        PolicyServices {
            rls: &store,
            audit: &audit,
            crs_set: nodedb_crs::CustomCrsSet::empty(),
        },
    );
    assert!(
        root_policy
            .evaluate(&CrdtPreviewResult {
                post_image_msgpack: vec![0; nodedb_crdt::DEFAULT_MAX_POST_IMAGE_BYTES + 1],
                pre_image_msgpack: vec![0xc0],
                imported_ops: 1,
                trimmed_ops: 0,
                frontier_digest: [0; 32],
            })
            .is_ok()
    );
}

#[test]
fn identity_constructor_binds_server_selected_database_for_rls() {
    let store = store_with(Some(RlsPredicate::Compare {
        field: "database_id".into(),
        op: CompareOp::Eq,
        value: PredicateValue::AuthRef("database_id".into()),
    }));
    let principal = identity(false);
    let audit = NoopAuditEmitter;
    let policy = ExternalCrdtPostImagePolicy::from_identity(
        principal.tenant_id,
        nodedb_types::DatabaseId::new(7),
        "orders",
        &principal,
        "test".into(),
        PolicyServices {
            rls: &store,
            audit: &audit,
            crs_set: nodedb_crs::CustomCrsSet::empty(),
        },
    );

    assert!(
        policy
            .evaluate(&preview(Some(Value::from(
                serde_json::json!({"database_id": 7})
            ))))
            .is_ok()
    );
    assert!(matches!(
        policy.evaluate(&preview(Some(Value::from(
            serde_json::json!({"database_id": 8})
        )))),
        Err(crate::Error::RejectedAuthz { .. })
    ));
}

#[test]
fn verified_jwt_context_resolves_org_id_and_id_without_unresolved_variable() {
    let store = store_with(Some(RlsPredicate::And(vec![
        RlsPredicate::Compare {
            field: "org_id".into(),
            op: CompareOp::Eq,
            value: PredicateValue::AuthRef("org_id".into()),
        },
        RlsPredicate::Compare {
            field: "owner_id".into(),
            op: CompareOp::Eq,
            value: PredicateValue::AuthRef("id".into()),
        },
    ])));
    let principal = identity(false);
    let claims = JwtClaims {
        sub: "jwt-sub-42".into(),
        tenant_id: 1,
        roles: vec!["readwrite".into()],
        exp: 2_000_000_000,
        nbf: 0,
        iat: 1_700_000_000,
        iss: "https://issuer.example".into(),
        aud: vec!["nodedb".into()],
        user_id: 42,
        jti: None,
        sid: None,
        token_use: None,
        is_superuser: false,
        extra: HashMap::from([("org_id".into(), serde_json::json!("org_acme"))]),
    };
    let verified = VerifiedJwtClaims::new_for_test(claims);
    let auth = AuthContext::from_verified_jwt(&verified, &principal, "sync-jwt-test".into());
    let audit = NoopAuditEmitter;
    let policy = ExternalCrdtPostImagePolicy::with_auth(
        principal.tenant_id,
        "orders",
        auth,
        PolicyServices {
            rls: &store,
            audit: &audit,
            crs_set: nodedb_crs::CustomCrsSet::empty(),
        },
    );

    policy
        .evaluate(&preview(Some(Value::from(
            serde_json::json!({"org_id": "org_acme", "owner_id": "42"}),
        ))))
        .expect("claim-enriched context must resolve $auth.org_id and $auth.id");

    let wrong_org = policy.evaluate(&preview(Some(Value::from(
        serde_json::json!({"org_id": "org_other", "owner_id": "42"}),
    ))));
    assert!(matches!(wrong_org, Err(crate::Error::RejectedAuthz { .. })));

    let wrong_owner = policy.evaluate(&preview(Some(Value::from(
        serde_json::json!({"org_id": "org_acme", "owner_id": "99"}),
    ))));
    assert!(matches!(
        wrong_owner,
        Err(crate::Error::RejectedAuthz { .. })
    ));
}

#[test]
fn crdt_policy_denies_overwriting_another_orgs_row_even_when_post_image_matches() {
    let store = store_with(Some(RlsPredicate::Compare {
        field: "org_id".into(),
        op: CompareOp::Eq,
        value: PredicateValue::AuthRef("org_id".into()),
    }));
    let principal = identity(false);
    let claims = JwtClaims {
        sub: "jwt-sub-org-a".into(),
        tenant_id: 1,
        roles: vec!["readwrite".into()],
        exp: 2_000_000_000,
        nbf: 0,
        iat: 1_700_000_000,
        iss: "https://issuer.example".into(),
        aud: vec!["nodedb".into()],
        user_id: 42,
        jti: None,
        sid: None,
        token_use: None,
        is_superuser: false,
        extra: HashMap::from([("org_id".into(), serde_json::json!("org-a"))]),
    };
    let auth = AuthContext::from_verified_jwt(
        &VerifiedJwtClaims::new_for_test(claims),
        &principal,
        "sync-preimage-test".into(),
    );
    let audit = NoopAuditEmitter;
    let policy = ExternalCrdtPostImagePolicy::with_auth(
        principal.tenant_id,
        "orders",
        auth,
        PolicyServices {
            rls: &store,
            audit: &audit,
            crs_set: nodedb_crs::CustomCrsSet::empty(),
        },
    );

    let takeover = CrdtPreviewResult {
        pre_image_msgpack: zerompk::to_msgpack_vec(&Some(Value::from(
            serde_json::json!({"org_id": "org-b", "note": "secret"}),
        )))
        .expect("encode pre-image"),
        post_image_msgpack: zerompk::to_msgpack_vec(&Some(Value::from(
            serde_json::json!({"org_id": "org-a", "note": "overwritten"}),
        )))
        .expect("encode post-image"),
        imported_ops: 1,
        trimmed_ops: 0,
        frontier_digest: [9; 32],
    };
    assert!(
        matches!(
            policy.evaluate(&takeover),
            Err(crate::Error::RejectedAuthz { .. })
        ),
        "delta reassigning org_id from org-b to org-a must be denied"
    );

    let own_row = CrdtPreviewResult {
        pre_image_msgpack: zerompk::to_msgpack_vec(&Some(Value::from(
            serde_json::json!({"org_id": "org-a", "note": "old"}),
        )))
        .expect("encode pre-image"),
        ..takeover
    };
    policy
        .evaluate(&own_row)
        .expect("updating org-a's own row must succeed");
}
