use crate::bridge::expr_eval::SqlExpr;
use crate::control::security::redaction::{RedactionMode, RedactionPolicy, RedactionRule};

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

fn agg(function: AggFunction, source_column: &str) -> AggregateExpr {
    AggregateExpr {
        function,
        source_column: source_column.to_string(),
        output_column: "out".to_string(),
    }
}

fn assert_refused(result: crate::Result<()>) {
    match result {
        Err(crate::Error::RejectedAuthz { .. }) => {}
        other => panic!("expected RejectedAuthz, got {other:?}"),
    }
}

#[test]
fn cagg_refuses_redacted_group_by_and_non_count_aggregates() {
    let store = store_with_rule("2/metrics", "analyst", "secret_val");
    assert_refused(refuse_redacted_aggregate_columns(
        &store,
        TENANT,
        "2/metrics",
        &["secret_val".to_string()],
        &[agg(AggFunction::Count, "*")],
    ));
    assert_refused(refuse_redacted_aggregate_columns(
        &store,
        TENANT,
        "2/metrics",
        &["region".to_string()],
        &[agg(AggFunction::Sum, "secret_val")],
    ));
    assert_refused(refuse_redacted_aggregate_columns(
        &store,
        TENANT,
        "2/metrics",
        &["region".to_string()],
        &[agg(AggFunction::Percentile(0.95), "secret_val")],
    ));
}

#[test]
fn cagg_allows_count_over_redacted_collection() {
    let store = store_with_rule("2/metrics", "analyst", "secret_val");
    assert!(
        refuse_redacted_aggregate_columns(
            &store,
            TENANT,
            "2/metrics",
            &["region".to_string()],
            &[agg(AggFunction::Count, "*"), agg(AggFunction::Sum, "cpu")],
        )
        .is_ok()
    );
}

#[test]
fn view_refuses_direct_join_subquery_and_cte_redacted_sources() {
    let store = store_with_rule("2/secret_users", "support", "ssn");
    let db = DatabaseId::new(2);

    assert_refused(refuse_redacted_view_sources(
        &store,
        TENANT,
        db,
        "secret_users",
        "SELECT id FROM secret_users",
    ));
    assert_refused(refuse_redacted_view_sources(
        &store,
        TENANT,
        db,
        "public_orders",
        "SELECT o.id FROM public_orders o JOIN secret_users u ON o.uid = u.id",
    ));
    assert_refused(refuse_redacted_view_sources(
        &store,
        TENANT,
        db,
        "public_orders",
        "SELECT id FROM public_orders WHERE EXISTS (SELECT 1 FROM secret_users)",
    ));
    assert_refused(refuse_redacted_view_sources(
        &store,
        TENANT,
        db,
        "public_orders",
        "WITH hidden AS (SELECT id FROM secret_users) SELECT * FROM hidden",
    ));
    // Shadowing the redacted collection name with a non-recursive CTE that reads itself
    // must still refuse the inner real table read.
    assert_refused(refuse_redacted_view_sources(
        &store,
        TENANT,
        db,
        "public_orders",
        "WITH secret_users AS (SELECT id FROM secret_users) SELECT * FROM secret_users",
    ));
}

#[test]
fn view_allows_unredacted_sources_and_non_recursive_safe_cte_shadow() {
    let store = store_with_rule("secret_users", "support", "ssn");
    let db = DatabaseId::DEFAULT;

    assert!(
        refuse_redacted_view_sources(
            &store,
            TENANT,
            db,
            "public_orders",
            "WITH secret_users AS (SELECT id FROM public_orders) SELECT * FROM secret_users",
        )
        .is_ok()
    );
}

#[test]
fn materialized_sum_refuses_redacted_join_or_value_column() {
    let store = store_with_rule("2/ledger", "auditor", "secret_amt");
    assert_refused(refuse_redacted_materialized_sum(
        &store,
        TENANT,
        "2/ledger",
        "account_id",
        &SqlExpr::Column("secret_amt".to_string()),
    ));
    assert_refused(refuse_redacted_materialized_sum(
        &store,
        TENANT,
        "2/ledger",
        "secret_amt",
        &SqlExpr::Column("amount".to_string()),
    ));
    assert!(
        refuse_redacted_materialized_sum(
            &store,
            TENANT,
            "2/ledger",
            "account_id",
            &SqlExpr::Column("amount".to_string()),
        )
        .is_ok()
    );
}
