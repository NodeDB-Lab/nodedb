use super::*;
use crate::control::security::auth_context::AuthContext;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, Role};
use crate::control::security::predicate_eval::{combine_policies, substitute_to_scan_filters};
use crate::control::security::predicate_parser::{parse_predicate, validate_auth_refs};
use crate::types::TenantId;

fn make_auth() -> AuthContext {
    let identity = AuthenticatedIdentity::new_regular(
        123,
        "alice",
        TenantId::new(1),
        AuthMethod::ApiKey,
        vec![Role::ReadWrite],
        None,
        crate::control::security::identity::DatabaseSet::Some(smallvec::smallvec![
            nodedb_types::id::DatabaseId::DEFAULT,
        ]),
    );
    AuthContext::from_identity(&identity, "test-session".into())
}

#[test]
fn simple_equality_substitution() {
    let pred = RlsPredicate::Compare {
        field: "user_id".into(),
        op: CompareOp::Eq,
        value: PredicateValue::AuthRef("id".into()),
    };
    let auth = make_auth();
    let filters = substitute_to_scan_filters(&pred, &auth).unwrap();
    assert_eq!(filters.len(), 1);
    assert_eq!(filters[0].field, "user_id");
    assert_eq!(filters[0].op, crate::bridge::scan_filter::FilterOp::Eq);
    assert_eq!(filters[0].value, nodedb_types::Value::String("123".into()));
}

/// `$auth.quota_remaining('<scope>')` resolves through the same
/// pre-computed `metadata["quota_remaining.<scope>"]` mechanism
/// `scope_status` already uses — this test pins that seam directly
/// rather than through a full RLS policy, since the metadata is
/// populated by `enrich_auth_context_with_scopes`
/// (`control::security::scope::enrichment`), not by this module.
#[test]
fn quota_remaining_auth_func_resolves_from_metadata() {
    let mut auth = make_auth();
    auth.metadata.insert(
        "quota_remaining.pro:all".into(),
        nodedb_types::Value::Integer(750),
    );
    let value = PredicateValue::AuthFunc {
        func: "quota_remaining".into(),
        args: vec!["pro:all".into()],
    };
    assert_eq!(value.resolve(&auth), Some(serde_json::json!(750)));
}

#[test]
fn quota_pct_auth_func_resolves_from_metadata() {
    let mut auth = make_auth();
    auth.metadata
        .insert("quota_pct.pro:all".into(), nodedb_types::Value::Float(0.25));
    let value = PredicateValue::AuthFunc {
        func: "quota_pct".into(),
        args: vec!["pro:all".into()],
    };
    assert_eq!(value.resolve(&auth), Some(serde_json::json!(0.25)));
}

/// Before enrichment writes the metadata key (or for a scope with no
/// quota defined), `quota_remaining`/`quota_pct` resolve to `None` —
/// which fails an RLS predicate closed rather than panicking. This is
/// the exact gap `enrich_auth_context_with_scopes` exists to close for
/// every held scope with a quota defined.
#[test]
fn quota_remaining_auth_func_fails_closed_when_metadata_absent() {
    let auth = make_auth();
    let value = PredicateValue::AuthFunc {
        func: "quota_remaining".into(),
        args: vec!["pro:all".into()],
    };
    assert_eq!(value.resolve(&auth), None);
}

#[test]
fn literal_comparison() {
    let pred = RlsPredicate::Compare {
        field: "status".into(),
        op: CompareOp::Eq,
        value: PredicateValue::Literal(serde_json::json!("active")),
    };
    let auth = make_auth();
    let filters = substitute_to_scan_filters(&pred, &auth).unwrap();
    assert_eq!(
        filters[0].value,
        nodedb_types::Value::String("active".into())
    );
}

#[test]
fn auth_contains_check() {
    let pred = RlsPredicate::Contains {
        set: PredicateValue::AuthRef("roles".into()),
        element: PredicateValue::Literal(serde_json::json!("readwrite")),
    };
    let auth = make_auth();
    let filters = substitute_to_scan_filters(&pred, &auth).unwrap();
    assert_eq!(
        filters[0].op,
        crate::bridge::scan_filter::FilterOp::MatchAll
    );
}

#[test]
fn field_contains_auth_ref() {
    let pred = RlsPredicate::Contains {
        set: PredicateValue::Field("allowed_users".into()),
        element: PredicateValue::AuthRef("id".into()),
    };
    let auth = make_auth();
    let filters = substitute_to_scan_filters(&pred, &auth).unwrap();
    assert_eq!(filters[0].field, "allowed_users");
    assert_eq!(
        filters[0].op,
        crate::bridge::scan_filter::FilterOp::ArrayContains
    );
    assert_eq!(filters[0].value, nodedb_types::Value::String("123".into()));
}

#[test]
fn and_combination() {
    let pred = RlsPredicate::And(vec![
        RlsPredicate::Compare {
            field: "tenant_id".into(),
            op: CompareOp::Eq,
            value: PredicateValue::AuthRef("tenant_id".into()),
        },
        RlsPredicate::Compare {
            field: "status".into(),
            op: CompareOp::Eq,
            value: PredicateValue::Literal(serde_json::json!("published")),
        },
    ]);
    let auth = make_auth();
    let filters = substitute_to_scan_filters(&pred, &auth).unwrap();
    assert_eq!(filters.len(), 2);
}

#[test]
fn or_combination() {
    let pred = RlsPredicate::Or(vec![
        RlsPredicate::Compare {
            field: "owner".into(),
            op: CompareOp::Eq,
            value: PredicateValue::AuthRef("id".into()),
        },
        RlsPredicate::Compare {
            field: "visibility".into(),
            op: CompareOp::Eq,
            value: PredicateValue::Literal(serde_json::json!("public")),
        },
    ]);
    let auth = make_auth();
    let filters = substitute_to_scan_filters(&pred, &auth).unwrap();
    assert_eq!(filters.len(), 1);
    assert_eq!(filters[0].op, crate::bridge::scan_filter::FilterOp::Or);
    assert_eq!(filters[0].clauses.len(), 2);
}

#[test]
fn missing_auth_ref_denies() {
    let pred = RlsPredicate::Compare {
        field: "org_id".into(),
        op: CompareOp::Eq,
        value: PredicateValue::AuthRef("nonexistent_field".into()),
    };
    let auth = make_auth();
    assert!(substitute_to_scan_filters(&pred, &auth).is_none());
}

#[test]
fn policy_combination_permissive_and_restrictive() {
    let policies = vec![
        (
            RlsPredicate::Compare {
                field: "user_id".into(),
                op: CompareOp::Eq,
                value: PredicateValue::AuthRef("id".into()),
            },
            PolicyMode::Permissive,
        ),
        (
            RlsPredicate::Compare {
                field: "status".into(),
                op: CompareOp::Eq,
                value: PredicateValue::Literal(serde_json::json!("active")),
            },
            PolicyMode::Restrictive,
        ),
    ];
    let auth = make_auth();
    let filters = combine_policies(&policies, &auth).unwrap();
    assert_eq!(filters.len(), 2);
}

#[test]
fn empty_policies_allow_all() {
    let auth = make_auth();
    let filters = combine_policies(&[], &auth).unwrap();
    assert!(filters.is_empty());
}

#[test]
fn parse_simple_equality() {
    let pred = parse_predicate("user_id = $auth.id").unwrap();
    match pred {
        RlsPredicate::Compare { field, op, value } => {
            assert_eq!(field, "user_id");
            assert_eq!(op, CompareOp::Eq);
            assert!(matches!(value, PredicateValue::AuthRef(ref f) if f == "id"));
        }
        _ => panic!("expected Compare"),
    }
}

#[test]
fn parse_and_or() {
    let pred = parse_predicate("user_id = $auth.id AND status = 'active' OR visibility = 'public'")
        .unwrap();
    assert!(matches!(pred, RlsPredicate::Or(_)));
}

#[test]
fn parse_parenthesized() {
    let pred =
        parse_predicate("(user_id = $auth.id OR shared = true) AND status = 'active'").unwrap();
    assert!(matches!(pred, RlsPredicate::And(_)));
}

#[test]
fn parse_contains() {
    let pred = parse_predicate("$auth.roles CONTAINS 'admin'").unwrap();
    assert!(matches!(pred, RlsPredicate::Contains { .. }));
}

#[test]
fn parse_intersects() {
    let pred = parse_predicate("allowed_groups INTERSECTS $auth.groups").unwrap();
    assert!(matches!(pred, RlsPredicate::Intersects { .. }));
}

#[test]
fn parse_not() {
    let pred = parse_predicate("NOT status = 'archived'").unwrap();
    assert!(matches!(pred, RlsPredicate::Not(_)));
}

#[test]
fn validate_auth_refs_passes() {
    let pred = parse_predicate("user_id = $auth.id AND $auth.roles CONTAINS 'admin'").unwrap();
    assert!(validate_auth_refs(&pred).is_ok());
}

#[test]
fn validate_auth_refs_rejects_unknown() {
    let pred = parse_predicate("user_id = $auth.foobar").unwrap();
    assert!(validate_auth_refs(&pred).is_err());
}

#[test]
fn validate_auth_refs_allows_metadata() {
    let pred = parse_predicate("plan = $auth.metadata.plan").unwrap();
    assert!(validate_auth_refs(&pred).is_ok());
}

#[test]
fn not_negation_produces_correct_op() {
    let pred = RlsPredicate::Not(Box::new(RlsPredicate::Compare {
        field: "active".into(),
        op: CompareOp::Eq,
        value: PredicateValue::Literal(serde_json::json!(true)),
    }));
    let auth = make_auth();
    let filters = substitute_to_scan_filters(&pred, &auth).unwrap();
    assert_eq!(filters[0].op, crate::bridge::scan_filter::FilterOp::Ne);
}
