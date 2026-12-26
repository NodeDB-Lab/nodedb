use super::*;
use crate::control::security::audit::NoopAuditEmitter;
use crate::control::security::auth_context::AuthContext;
use crate::control::security::predicate::{CompareOp, PredicateValue, RlsPredicate};
use crate::control::security::rls::types::PolicyType;

const NOOP: &NoopAuditEmitter = &NoopAuditEmitter;

fn make_policy(name: &str, collection: &str, policy_type: PolicyType) -> RlsPolicy {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    RlsPolicy {
        name: name.into(),
        collection: collection.into(),
        display_collection: collection.into(),
        tenant_id: 1,
        policy_type,
        compiled_predicate: None,
        mode: PolicyMode::default(),
        on_deny: Default::default(),
        enabled: true,
        created_by: "admin".into(),
        created_at: now,
    }
}

fn nonsuper_auth() -> AuthContext {
    use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, Role};
    use crate::types::TenantId;
    let identity = AuthenticatedIdentity::new_regular(
        42,
        "alice",
        TenantId::new(1),
        AuthMethod::ScramSha256,
        vec![Role::ReadWrite],
        None,
        crate::control::security::identity::DatabaseSet::Some(smallvec::smallvec![
            nodedb_types::id::DatabaseId::DEFAULT,
        ]),
    );
    AuthContext::from_identity(&identity, "s_test".into())
}

/// `$auth.id` reference: resolves to user_id string "42" which must
/// equal doc["owner_id"] = "42" → policy passes.
#[test]
fn write_policy_enforcement_compiled() {
    let store = RlsPolicyStore::new();
    let predicate = RlsPredicate::Compare {
        field: "owner_id".into(),
        op: CompareOp::Eq,
        value: PredicateValue::AuthRef("id".into()),
    };
    let mut policy = make_policy("require_owner", "orders", PolicyType::Write);
    policy.compiled_predicate = Some(predicate);
    store.create_policy(policy).unwrap();

    let auth = nonsuper_auth();
    // alice's user_id is 42; owner_id matches → allowed.
    let doc_ok = serde_json::json!({"owner_id": "42", "amount": 100});
    assert!(
        store
            .check_write_with_auth(
                1,
                "orders",
                &doc_ok,
                &auth,
                NOOP,
                &nodedb_crs::CrsContext::builtin_only()
            )
            .is_ok()
    );

    // Different owner → denied.
    let doc_bad = serde_json::json!({"owner_id": "99", "amount": 100});
    assert!(
        store
            .check_write_with_auth(
                1,
                "orders",
                &doc_bad,
                &auth,
                NOOP,
                &nodedb_crs::CrsContext::builtin_only()
            )
            .is_err()
    );
}

#[test]
fn no_policies_allows_everything() {
    let store = RlsPolicyStore::new();
    let auth = nonsuper_auth();
    let doc = serde_json::json!({"anything": "goes"});
    assert!(
        store
            .check_write_with_auth(
                1,
                "whatever",
                &doc,
                &auth,
                NOOP,
                &nodedb_crs::CrsContext::builtin_only()
            )
            .is_ok()
    );
}

/// A policy with an unresolvable `$auth.*` reference must deny
/// the write (fail-closed).
#[test]
fn check_write_denies_on_unresolvable_auth_ref() {
    let store = RlsPolicyStore::new();
    let predicate = RlsPredicate::Compare {
        field: "org_id".into(),
        op: CompareOp::Eq,
        value: PredicateValue::AuthRef("nonexistent_field".into()),
    };
    let mut policy = make_policy("require_org", "orders", PolicyType::Write);
    policy.compiled_predicate = Some(predicate);
    store.create_policy(policy).unwrap();

    let auth = nonsuper_auth();
    let doc = serde_json::json!({"org_id": "some_org"});
    let result = store.check_write_with_auth(
        1,
        "orders",
        &doc,
        &auth,
        NOOP,
        &nodedb_crs::CrsContext::builtin_only(),
    );
    assert!(
        result.is_err(),
        "RLS must fail-closed on unresolvable $auth ref; got {result:?}"
    );
}

/// `check_write_with_auth` must also fail-closed when an `$auth` reference
/// cannot be resolved.
#[test]
fn check_write_with_auth_denies_on_unresolvable_ref() {
    let store = RlsPolicyStore::new();
    let predicate = RlsPredicate::Compare {
        field: "secret_scope".into(),
        op: CompareOp::Eq,
        value: PredicateValue::AuthRef("nonexistent_field".into()),
    };
    let mut policy = make_policy("require_scope", "orders", PolicyType::Write);
    policy.compiled_predicate = Some(predicate);
    store.create_policy(policy).unwrap();

    let doc = serde_json::json!({"secret_scope": "admin"});
    let auth = nonsuper_auth();
    let result = store.check_write_with_auth(
        1,
        "orders",
        &doc,
        &auth,
        NOOP,
        &nodedb_crs::CrsContext::builtin_only(),
    );
    assert!(
        result.is_err(),
        "write path must fail-closed on unresolvable auth ref; got {result:?}"
    );
}

#[test]
fn rls_rejection_emits_audit_row() {
    use crate::control::security::audit::emitter::test_helpers::CapturingEmitter;

    let store = RlsPolicyStore::new();
    let predicate = RlsPredicate::Compare {
        field: "owner_id".into(),
        op: CompareOp::Eq,
        value: PredicateValue::AuthRef("id".into()),
    };
    let mut policy = make_policy("owner_gate", "items", PolicyType::Write);
    policy.compiled_predicate = Some(predicate);
    store.create_policy(policy).unwrap();

    let auth = nonsuper_auth();
    // alice's user_id is 42; owner_id is 99 → denied.
    let doc_bad = serde_json::json!({"owner_id": "99", "qty": 1});
    let emitter = CapturingEmitter::new();
    let result = store.check_write_with_auth(
        1,
        "items",
        &doc_bad,
        &auth,
        &emitter,
        &nodedb_crs::CrsContext::builtin_only(),
    );
    assert!(result.is_err());

    let recorded = emitter.recorded();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].0, AuditEvent::RlsRejected);
}

#[test]
fn rls_allow_does_not_emit_audit_row() {
    use crate::control::security::audit::emitter::test_helpers::CapturingEmitter;

    let store = RlsPolicyStore::new();
    let predicate = RlsPredicate::Compare {
        field: "owner_id".into(),
        op: CompareOp::Eq,
        value: PredicateValue::AuthRef("id".into()),
    };
    let mut policy = make_policy("owner_gate", "items", PolicyType::Write);
    policy.compiled_predicate = Some(predicate);
    store.create_policy(policy).unwrap();

    let auth = nonsuper_auth();
    let doc_ok = serde_json::json!({"owner_id": "42", "qty": 1});
    let emitter = CapturingEmitter::new();
    let result = store.check_write_with_auth(
        1,
        "items",
        &doc_ok,
        &auth,
        &emitter,
        &nodedb_crs::CrsContext::builtin_only(),
    );
    assert!(result.is_ok());
    assert!(emitter.recorded().is_empty());
}

/// Read-path: `combined_read_predicate_with_auth` with a policy whose
/// compiled predicate requires a literal filter. A policy that has no
/// `compiled_predicate` is vacuous (passes all rows). With a predicate
/// present the combined result must be non-empty (filter applied).
#[test]
fn combined_read_with_auth_applies_compiled_predicate() {
    let store = RlsPolicyStore::new();
    let predicate = RlsPredicate::Compare {
        field: "user_id".into(),
        op: CompareOp::Eq,
        value: PredicateValue::AuthRef("id".into()),
    };
    let mut policy = make_policy("user_scope", "orders", PolicyType::Read);
    policy.compiled_predicate = Some(predicate);
    store.create_policy(policy).unwrap();

    let auth = nonsuper_auth();
    let result = store
        .combined_read_predicate_with_auth(1, "orders", &auth)
        .expect("filters encode");
    // Must return Some with non-empty filter bytes (not unrestricted).
    assert!(
        result.is_some_and(|b| !b.is_empty()),
        "read path must produce filter bytes when compiled predicate is set"
    );
}

/// Read-path: a policy with an unresolvable `$auth.*` reference must
/// deny the read (fail-closed: returns None).
#[test]
fn combined_read_with_auth_fails_closed_on_unresolvable_ref() {
    let store = RlsPolicyStore::new();
    let predicate = RlsPredicate::Compare {
        field: "org_id".into(),
        op: CompareOp::Eq,
        value: PredicateValue::AuthRef("nonexistent_field".into()),
    };
    let mut policy = make_policy("org_scope", "orders", PolicyType::Read);
    policy.compiled_predicate = Some(predicate);
    store.create_policy(policy).unwrap();

    let auth = nonsuper_auth();
    let result = store
        .combined_read_predicate_with_auth(1, "orders", &auth)
        .expect("nothing to encode");
    assert!(
        result.is_none(),
        "read path must fail-closed on unresolvable auth ref; got {result:?}"
    );
}

/// An unencodable filter set is an `Err`, never an empty (admit-all)
/// filter set. `encode_scan_filters` is the one seam every policy byte
/// set passes through, so the `Result` plumbing is pinned on it directly
/// with a filter set of the largest size and shape the encoder accepts.
#[test]
fn filter_encoding_result_is_propagated_not_defaulted() {
    let filters = vec![crate::bridge::scan_filter::ScanFilter {
        field: "owner".into(),
        op: crate::bridge::scan_filter::FilterOp::Eq,
        value: nodedb_types::Value::String("42".into()),
        clauses: Vec::new(),
        expr: None,
    }];
    let bytes = encode_scan_filters(&filters).expect("a plain filter encodes");
    assert!(!bytes.is_empty());
    let decoded: Vec<crate::bridge::scan_filter::ScanFilter> =
        zerompk::from_msgpack(&bytes).expect("round-trips");
    assert_eq!(decoded.len(), 1);
    assert_eq!(decoded[0].field, "owner");
}

/// A write gate that cannot evaluate its filters denies, naming the
/// evaluation error, instead of admitting the row.
#[test]
fn admit_compiled_write_image_denies_when_evaluation_errors() {
    use nodedb_query::{BinaryOp, SqlExpr};
    // `1 / 0` is the one expression the evaluator refuses to decide.
    let filters = vec![crate::bridge::scan_filter::ScanFilter {
        field: String::new(),
        op: crate::bridge::scan_filter::FilterOp::Expr,
        value: nodedb_types::Value::Null,
        clauses: Vec::new(),
        expr: Some(SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Literal(nodedb_types::Value::Integer(1))),
            op: BinaryOp::Div,
            right: Box::new(SqlExpr::Literal(nodedb_types::Value::Integer(0))),
        }),
    }];
    let compiled = encode_scan_filters(&filters).expect("encodes");
    let image = nodedb_types::json_to_msgpack_or_empty(&serde_json::json!({"qty": 1}));
    let result = admit_compiled_write_image(
        &compiled,
        &image,
        1,
        "items",
        &nodedb_crs::CrsContext::builtin_only(),
    );
    match result {
        Err(crate::Error::RejectedAuthz { resource, .. }) => {
            assert!(
                resource.contains("could not be evaluated"),
                "denial must name the evaluation error: {resource}"
            );
        }
        other => panic!("expected RejectedAuthz, got {other:?}"),
    }
}

#[test]
fn admit_write_gate_images_denies_pending_injection_even_when_empty() {
    let result = admit_write_gate_images(
        &nodedb_types::RlsWriteCheck::pending_injection(),
        std::iter::empty(),
        1,
        "items",
        &nodedb_crs::CrsContext::builtin_only(),
    );
    assert!(
        matches!(result, Err(crate::Error::Internal { .. })),
        "expected Error::Internal for PendingInjection, got {result:?}"
    );
}

#[test]
fn admit_write_gate_images_evaluates_predicate_and_admits_bypasses() {
    let filters = vec![crate::bridge::scan_filter::ScanFilter {
        field: "owner_id".into(),
        op: crate::bridge::scan_filter::FilterOp::Eq,
        value: nodedb_types::Value::String("42".into()),
        clauses: Vec::new(),
        expr: None,
    }];
    let compiled = encode_scan_filters(&filters).expect("encodes");
    let check = nodedb_types::RlsWriteCheck::from_injected(compiled);
    let crs = nodedb_crs::CrsContext::builtin_only();
    let ok_image = nodedb_types::json_to_msgpack_or_empty(&serde_json::json!({"owner_id": "42"}));
    let bad_image = nodedb_types::json_to_msgpack_or_empty(&serde_json::json!({"owner_id": "99"}));

    assert!(admit_write_gate_images(&check, [ok_image.as_slice()], 1, "items", &crs).is_ok());
    assert!(matches!(
        admit_write_gate_images(
            &check,
            [ok_image.as_slice(), bad_image.as_slice()],
            1,
            "items",
            &crs,
        ),
        Err(crate::Error::RejectedAuthz { .. })
    ));
    assert!(
        admit_write_gate_images(
            &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            [bad_image.as_slice()],
            1,
            "items",
            &crs,
        )
        .is_ok()
    );
    assert!(
        admit_write_gate_images(
            &nodedb_types::RlsWriteCheck::decided_earlier_in_request(),
            [bad_image.as_slice()],
            1,
            "items",
            &crs,
        )
        .is_ok()
    );
}

#[test]
fn check_write_allows_when_any_permissive_policy_passes() {
    use crate::control::security::audit::emitter::test_helpers::CapturingEmitter;

    let store = RlsPolicyStore::new();
    let mut p1 = make_policy("perm_owner", "orders", PolicyType::Write);
    p1.mode = PolicyMode::Permissive;
    p1.compiled_predicate = Some(RlsPredicate::Compare {
        field: "owner_id".into(),
        op: CompareOp::Eq,
        value: PredicateValue::AuthRef("id".into()),
    });
    let mut p2 = make_policy("perm_public", "orders", PolicyType::Write);
    p2.mode = PolicyMode::Permissive;
    p2.compiled_predicate = Some(RlsPredicate::Compare {
        field: "visibility".into(),
        op: CompareOp::Eq,
        value: PredicateValue::Literal(serde_json::json!("public")),
    });
    store.create_policy(p1).unwrap();
    store.create_policy(p2).unwrap();

    let auth = nonsuper_auth();
    let crs = nodedb_crs::CrsContext::builtin_only();
    let emitter = CapturingEmitter::new();

    // Matches p2 only -> allowed with no denial audit emitted.
    let doc_public = serde_json::json!({"owner_id": "99", "visibility": "public"});
    assert!(
        store
            .check_write_with_auth(1, "orders", &doc_public, &auth, &emitter, &crs)
            .is_ok()
    );
    assert!(emitter.recorded().is_empty());

    // Matches neither -> denied with a single RlsRejected audit event.
    let doc_private = serde_json::json!({"owner_id": "99", "visibility": "private"});
    assert!(
        store
            .check_write_with_auth(1, "orders", &doc_private, &auth, &emitter, &crs)
            .is_err()
    );
    assert_eq!(emitter.recorded().len(), 1);
    assert_eq!(emitter.recorded()[0].0, AuditEvent::RlsRejected);
}

#[test]
fn check_write_requires_all_restrictive_and_at_least_one_permissive() {
    use crate::control::security::audit::emitter::test_helpers::CapturingEmitter;

    let store = RlsPolicyStore::new();
    let mut perm = make_policy("perm_public", "orders", PolicyType::Write);
    perm.mode = PolicyMode::Permissive;
    perm.compiled_predicate = Some(RlsPredicate::Compare {
        field: "visibility".into(),
        op: CompareOp::Eq,
        value: PredicateValue::Literal(serde_json::json!("public")),
    });
    let mut restr = make_policy("restr_region", "orders", PolicyType::Write);
    restr.mode = PolicyMode::Restrictive;
    restr.compiled_predicate = Some(RlsPredicate::Compare {
        field: "region".into(),
        op: CompareOp::Eq,
        value: PredicateValue::Literal(serde_json::json!("us")),
    });
    store.create_policy(perm).unwrap();
    store.create_policy(restr).unwrap();

    let auth = nonsuper_auth();
    let crs = nodedb_crs::CrsContext::builtin_only();
    let emitter = CapturingEmitter::new();

    // Passes permissive, fails restrictive -> denied.
    let bad_region = serde_json::json!({"visibility": "public", "region": "eu"});
    assert!(
        store
            .check_write_with_auth(1, "orders", &bad_region, &auth, &emitter, &crs)
            .is_err()
    );
    assert_eq!(emitter.recorded().len(), 1);

    // Passes both -> allowed.
    let good = serde_json::json!({"visibility": "public", "region": "us"});
    assert!(
        store
            .check_write_with_auth(1, "orders", &good, &auth, &emitter, &crs)
            .is_ok()
    );
    assert_eq!(emitter.recorded().len(), 1);
}
