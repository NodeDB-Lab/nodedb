use crate::control::security::redaction::{RedactionMode, RedactionPolicy, RedactionRule};
use crate::event::streaming_mv::types::AggFunction;

use super::*;

const TENANT: u64 = 1;

fn store_with_rule(collection: &str, role: &str, field: &str) -> RedactionStore {
    let store = RedactionStore::new();
    store.create_policy(RedactionPolicy {
        name: format!("{collection}_{role}_{field}"),
        tenant_id: TENANT,
        collection: collection.into(),
        display_collection: collection.into(),
        for_role: role.into(),
        rules: vec![RedactionRule {
            field: field.into(),
            mode: RedactionMode::Mask("***".into()),
        }],
    });
    store
}

fn agg(function: AggFunction, input_expr: &str) -> AggDef {
    AggDef {
        output_name: "out".into(),
        function,
        input_expr: input_expr.into(),
    }
}

fn check(
    store: &RedactionStore,
    source: Option<&str>,
    group_by: &[&str],
    aggregates: &[AggDef],
) -> crate::Result<()> {
    let group_by: Vec<String> = group_by.iter().map(|c| (*c).to_string()).collect();
    refuse_redacted_streaming_mv(store, TENANT, source, &group_by, aggregates)
}

fn assert_refused(result: crate::Result<()>) {
    match result {
        Err(crate::Error::RejectedAuthz { .. }) => {}
        other => panic!("expected RejectedAuthz refusal, got {other:?}"),
    }
}

/// The leak this closes: the group key IS the MV row's identity, so
/// grouping by a redacted column stores that column's cleartext values as
/// the keys of the view.
#[test]
fn group_by_a_redacted_column_is_refused() {
    let store = store_with_rule("users", "support", "email");
    assert_refused(check(
        &store,
        Some("users"),
        &["email"],
        &[agg(AggFunction::Count, "")],
    ));
}

/// An aggregate accumulates the stored value into the view's state, which
/// the SELECT-path mask never sees.
#[test]
fn aggregate_over_a_redacted_column_is_refused() {
    let store = store_with_rule("users", "support", "salary");
    assert_refused(check(
        &store,
        Some("users"),
        &["status"],
        &[agg(AggFunction::Sum, "salary")],
    ));
}

/// The same column reached through the `doc_get` form is the same column.
#[test]
fn aggregate_over_a_doc_get_wrapped_redacted_column_is_refused() {
    let store = store_with_rule("users", "support", "salary");
    assert_refused(check(
        &store,
        Some("users"),
        &[],
        &[agg(AggFunction::Sum, "doc_get(new_value, '$.salary')")],
    ));
}

/// The refusal is per column: a rule on another column of the same
/// collection must not block a view that never reads it.
#[test]
fn an_unredacted_column_on_a_redacted_collection_is_allowed() {
    let store = store_with_rule("users", "support", "email");
    assert!(
        check(
            &store,
            Some("users"),
            &["status"],
            &[agg(AggFunction::Sum, "total")],
        )
        .is_ok()
    );
}

/// …and per collection: a rule on another collection's column of the same
/// name does not reach this source.
#[test]
fn a_rule_on_another_collection_does_not_refuse() {
    let store = store_with_rule("users", "support", "email");
    assert!(
        check(
            &store,
            Some("orders"),
            &["email"],
            &[agg(AggFunction::Count, "")],
        )
        .is_ok()
    );
}

/// `COUNT(*)` reads no column, so it is never refused — a per-group event
/// count discloses nothing about a protected value.
#[test]
fn count_star_is_never_refused() {
    let store = store_with_rule("users", "support", "email");
    assert!(
        check(
            &store,
            Some("users"),
            &["status"],
            &[agg(AggFunction::Count, "")],
        )
        .is_ok()
    );
}

/// `COUNT(col)` counts the events where the column is not NULL, so its
/// state discloses the protected column.
#[test]
fn count_of_a_redacted_column_is_refused() {
    let store = store_with_rule("users", "support", "email");
    assert_refused(check(
        &store,
        Some("users"),
        &["status"],
        &[agg(AggFunction::Count, "email")],
    ));
}

/// A wildcard stream carries rows from every collection, so the column
/// cannot be cleared against one — it is matched tenant-wide instead of
/// passing unchecked.
#[test]
fn a_wildcard_source_matches_the_column_across_the_tenant() {
    let store = store_with_rule("users", "support", "email");
    assert_refused(check(
        &store,
        None,
        &["email"],
        &[agg(AggFunction::Count, "")],
    ));
    assert!(
        check(&store, None, &["status"], &[agg(AggFunction::Count, "")]).is_ok(),
        "a column no policy in the tenant names is still allowed"
    );
}

/// A policy belonging to another tenant must not refuse this one's view.
#[test]
fn another_tenants_policy_does_not_refuse() {
    let store = RedactionStore::new();
    store.create_policy(RedactionPolicy {
        name: "other".into(),
        tenant_id: TENANT + 1,
        collection: "users".into(),
        display_collection: "users".into(),
        for_role: "support".into(),
        rules: vec![RedactionRule {
            field: "email".into(),
            mode: RedactionMode::Mask("***".into()),
        }],
    });
    assert!(
        check(
            &store,
            Some("users"),
            &["email"],
            &[agg(AggFunction::Count, "")],
        )
        .is_ok()
    );
}

/// The refusal does not depend on which role holds the rule: the view is
/// read by every identity once it exists, so any policy at all is enough.
#[test]
fn any_roles_rule_refuses_regardless_of_who_creates_the_view() {
    let store = store_with_rule("users", "an_unrelated_role", "email");
    assert_refused(check(
        &store,
        Some("users"),
        &["email"],
        &[agg(AggFunction::Count, "")],
    ));
}
