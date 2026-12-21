use super::*;

fn binding() -> MaterializedSumBinding {
    MaterializedSumBinding {
        target_collection: "accounts".to_string(),
        target_column: "balance".to_string(),
        join_column: "account_id".to_string(),
        value_expr: nodedb_query::expr::SqlExpr::Column("amount".to_string()),
        declared_primary_key: None,
    }
}

fn row(account: &str) -> serde_json::Value {
    serde_json::json!({"account_id": account, "amount": 10})
}

#[test]
fn rows_contribute_their_current_join_value_once() {
    let keys = binding_join_keys(
        &binding(),
        &[],
        &[row("a1"), row("a1"), row("a2")],
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("fold succeeds");
    assert_eq!(keys, vec!["a1".to_string(), "a2".to_string()]);
}

/// A row that does not carry the join column is not in the binding, so it
/// needs no target resolved.
#[test]
fn a_row_without_the_join_column_needs_nothing() {
    let keys = binding_join_keys(
        &binding(),
        &[],
        &[serde_json::json!({"amount": 10})],
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("fold succeeds");
    assert!(keys.is_empty());
}

/// An assignment that rewrites the join key needs BOTH targets resolved:
/// the one the row leaves and the one it joins. Resolving only the old side
/// leaves the new target's total short by the row's whole value.
#[test]
fn rewriting_the_join_key_needs_both_sides() {
    let literal = nodedb_types::json_to_msgpack(&serde_json::json!("a9")).expect("encode");
    let updates = vec![("account_id".to_string(), UpdateValue::Literal(literal))];
    let keys = binding_join_keys(
        &binding(),
        &updates,
        &[row("a1")],
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("fold succeeds");
    assert_eq!(keys, vec!["a1".to_string(), "a9".to_string()]);
}

/// A statement that assigns the join column but matches no row needs no
/// target: there is nothing to move.
#[test]
fn an_assignment_with_no_matched_rows_needs_nothing() {
    let literal = nodedb_types::json_to_msgpack(&serde_json::json!("a9")).expect("encode");
    let updates = vec![("account_id".to_string(), UpdateValue::Literal(literal))];
    let keys = binding_join_keys(
        &binding(),
        &updates,
        &[],
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("fold succeeds");
    assert!(keys.is_empty());
}

/// An expression assignment is evaluated per row against its PRE-image.
#[test]
fn an_expression_assignment_contributes_its_evaluated_value() {
    let updates = vec![(
        "account_id".to_string(),
        UpdateValue::Expr(nodedb_query::expr::SqlExpr::Column("owner".to_string())),
    )];
    let rows = vec![serde_json::json!({"account_id": "a1", "owner": "a7"})];
    let keys = binding_join_keys(
        &binding(),
        &updates,
        &rows,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("fold succeeds");
    assert_eq!(keys, vec!["a1".to_string(), "a7".to_string()]);
}

#[test]
fn a_covered_resolution_reports_nothing_missing() {
    let resolved = vec![ResolvedSumTarget::new(
        "accounts",
        "a1",
        nodedb_types::Surrogate::new(4),
    )];
    assert_eq!(
        missing_join_key("accounts", &["a1".to_string()], &resolved),
        None
    );
}

#[test]
fn an_uncovered_join_value_is_reported() {
    let resolved = vec![ResolvedSumTarget::new(
        "accounts",
        "a1",
        nodedb_types::Surrogate::new(4),
    )];
    assert_eq!(
        missing_join_key("accounts", &["a1".to_string(), "a2".to_string()], &resolved),
        Some("a2")
    );
}

/// A resolution entry for ANOTHER target that carries the same join value
/// covers nothing here. Reported as missing, the statement retries against a
/// fresh recon rather than folding this binding's delta into the other
/// binding's row.
#[test]
fn a_sibling_targets_entry_does_not_cover_this_binding() {
    let resolved = vec![ResolvedSumTarget::new(
        "accounts",
        "a1",
        nodedb_types::Surrogate::new(4),
    )];
    assert_eq!(
        missing_join_key("audit_totals", &["a1".to_string()], &resolved),
        Some("a1")
    );
}

#[test]
fn integer_and_bool_join_keys_extract_across_rows_and_updates() {
    let int_lit = nodedb_types::json_to_msgpack(&serde_json::json!(99)).expect("encode");
    let int_keys = binding_join_keys(
        &binding(),
        &[("account_id".to_string(), UpdateValue::Literal(int_lit))],
        &[serde_json::json!({"account_id": 42, "amount": 10})],
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("extract int keys");
    assert_eq!(int_keys, vec!["42".to_string(), "99".to_string()]);

    let bool_lit = nodedb_types::json_to_msgpack(&serde_json::json!(false)).expect("encode");
    let bool_keys = binding_join_keys(
        &binding(),
        &[("account_id".to_string(), UpdateValue::Literal(bool_lit))],
        &[serde_json::json!({"account_id": true, "amount": 10})],
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("extract bool keys");
    assert_eq!(bool_keys, vec!["false".to_string(), "true".to_string()]);
}
