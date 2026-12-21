use super::*;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, DatabaseSet, Role};
use crate::types::TenantId;
use nodedb_types::datetime::NdbDateTime;
use nodedb_types::id::DatabaseId;
use nodedb_types::json_msgpack::InstantKind;

fn test_identity() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        42,
        "alice",
        TenantId::new(1),
        AuthMethod::ScramSha256,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
    )
}

fn auth_with_database(db_id: DatabaseId) -> AuthContext {
    let mut ctx = AuthContext::from_identity(&test_identity(), "s_test".into());
    ctx.database_id = Some(db_id);
    ctx
}

fn auth_without_database() -> AuthContext {
    AuthContext::from_identity(&test_identity(), "s_test".into())
}

/// `$auth.database_id` resolves to the session's database id and the
/// predicate produces the correct ScanFilter value.
#[test]
fn database_id_auth_ref_substitutes_correctly() {
    let db_id = DatabaseId::new(99);
    let auth = auth_with_database(db_id);

    let predicate = RlsPredicate::Compare {
        field: "owning_db".into(),
        op: CompareOp::Eq,
        value: PredicateValue::AuthRef("database_id".into()),
    };

    let filters = substitute_to_scan_filters(&predicate, &auth)
        .expect("should resolve when database_id is set");
    assert_eq!(filters.len(), 1);
    assert_eq!(filters[0].field, "owning_db");
    match &filters[0].value {
        nodedb_types::Value::Integer(n) => assert_eq!(*n as u64, db_id.as_u64()),
        other => panic!("expected numeric value, got {:?}", other),
    }
}

/// When `database_id` is `None` the predicate fails closed (returns None).
#[test]
fn database_id_auth_ref_fails_closed_when_none() {
    let auth = auth_without_database();

    let predicate = RlsPredicate::Compare {
        field: "owning_db".into(),
        op: CompareOp::Eq,
        value: PredicateValue::AuthRef("database_id".into()),
    };

    let result = substitute_to_scan_filters(&predicate, &auth);
    assert!(
        result.is_none(),
        "predicate must fail closed when database_id is None"
    );
}

/// `combine_policies` with a single permissive database_id policy produces
/// the correct ScanFilter when the session has a bound database.
#[test]
fn combine_database_id_policy_passes_when_set() {
    let db_id = DatabaseId::new(77);
    let auth = auth_with_database(db_id);

    let predicate = RlsPredicate::Compare {
        field: "db".into(),
        op: CompareOp::Eq,
        value: PredicateValue::AuthRef("database_id".into()),
    };

    let policies = [(predicate, PolicyMode::Permissive)];
    let filters = combine_policies(&policies, &auth);
    assert!(
        filters.as_ref().is_some_and(|v| !v.is_empty()),
        "should produce scan filters when database_id is bound"
    );
}

/// A typed instant literal lowers to the typed `ScanFilter.value` of its
/// declared kind, so the Data Plane compares an instant with an instant.
#[test]
fn instant_literal_lowers_to_a_typed_scan_value() {
    let auth = auth_without_database();
    let at = NdbDateTime::from_micros(1_583_402_400_000_000);

    let naive = RlsPredicate::Compare {
        field: "captured_at".into(),
        op: CompareOp::Gte,
        value: PredicateValue::Instant {
            at,
            kind: InstantKind::Naive,
        },
    };
    let filters = substitute_to_scan_filters(&naive, &auth).expect("an instant resolves");
    assert_eq!(filters.len(), 1);
    assert_eq!(filters[0].field, "captured_at");
    assert_eq!(filters[0].op, FilterOp::Gte);
    assert_eq!(filters[0].value, nodedb_types::Value::NaiveDateTime(at));

    let zoned = RlsPredicate::Compare {
        field: "captured_at".into(),
        op: CompareOp::Lt,
        value: PredicateValue::Instant {
            at,
            kind: InstantKind::Utc,
        },
    };
    let filters = substitute_to_scan_filters(&zoned, &auth).expect("an instant resolves");
    assert_eq!(filters[0].value, nodedb_types::Value::DateTime(at));
}

/// `NOT` over an instant comparison negates the operator and keeps the
/// typed value.
#[test]
fn negated_instant_comparison_keeps_the_typed_value() {
    let auth = auth_without_database();
    let at = NdbDateTime::from_micros(1_583_402_400_000_000);
    let predicate = RlsPredicate::Not(Box::new(RlsPredicate::Compare {
        field: "captured_at".into(),
        op: CompareOp::Gte,
        value: PredicateValue::Instant {
            at,
            kind: InstantKind::Naive,
        },
    }));
    let filters = substitute_to_scan_filters(&predicate, &auth).expect("resolves");
    assert_eq!(filters[0].op, FilterOp::Lt);
    assert_eq!(filters[0].value, nodedb_types::Value::NaiveDateTime(at));
}
