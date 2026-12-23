use super::*;
use std::str::FromStr;

fn binding() -> MaterializedSumBinding {
    MaterializedSumBinding {
        target_collection: "accounts".to_string(),
        target_column: "balance".to_string(),
        join_column: "account_id".to_string(),
        value_expr: nodedb_query::expr::SqlExpr::Column("amount".to_string()),
        declared_primary_key: None,
    }
}

fn row(account: &str, amount: i64) -> serde_json::Value {
    serde_json::json!({"account_id": account, "amount": amount})
}

/// A page of rows against one account settles as ONE delta: the target row
/// is read and written once, whichever plane performs the write.
#[test]
fn rows_against_one_target_coalesce() {
    let deltas = binding_insert_deltas(
        &binding(),
        &[row("a1", 25), row("a1", 75)],
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("fold succeeds");
    assert_eq!(
        deltas,
        vec![("a1".to_string(), Decimal::from_str("100").expect("decimal"))]
    );
}

/// A row that carries no join value is not in the binding, so it owes no
/// target anything — the same conclusion the Data-Plane fold reaches.
#[test]
fn a_row_without_the_join_column_owes_nothing() {
    let deltas = binding_insert_deltas(
        &binding(),
        &[serde_json::json!({"amount": 25})],
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("fold succeeds");
    assert!(deltas.is_empty());
}

#[test]
fn a_string_amount_parses_exactly() {
    let doc = serde_json::json!({"account_id": "a1", "amount": "1500.75"});
    assert_eq!(
        binding_amount(&binding(), &doc, &nodedb_crs::CrsContext::builtin_only())
            .expect("evaluate"),
        Decimal::from_str("1500.75").expect("decimal")
    );
}

#[test]
fn integer_and_bool_join_keys_fold_deltas() {
    let int_deltas = binding_insert_deltas(
        &binding(),
        &[
            serde_json::json!({"account_id": 42, "amount": 10}),
            serde_json::json!({"account_id": -7, "amount": 5}),
        ],
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("fold integer keys");
    assert_eq!(
        int_deltas,
        vec![
            ("42".to_string(), Decimal::from_str("10").expect("decimal")),
            ("-7".to_string(), Decimal::from_str("5").expect("decimal")),
        ]
    );

    let bool_deltas = binding_insert_deltas(
        &binding(),
        &[
            serde_json::json!({"account_id": true, "amount": 3}),
            serde_json::json!({"account_id": false, "amount": 4}),
        ],
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("fold bool keys");
    assert_eq!(
        bool_deltas,
        vec![
            ("true".to_string(), Decimal::from_str("3").expect("decimal")),
            (
                "false".to_string(),
                Decimal::from_str("4").expect("decimal")
            ),
        ]
    );
}

#[test]
fn overflow_returns_out_of_range_instead_of_panicking() {
    let big = "79000000000000000000000000000";
    let docs = vec![
        serde_json::json!({"account_id": "a1", "amount": big}),
        serde_json::json!({"account_id": "a1", "amount": big}),
    ];
    let err = binding_insert_deltas(&binding(), &docs, &nodedb_crs::CrsContext::builtin_only())
        .expect_err("overflow must return error");
    assert!(matches!(err, crate::Error::NumericValueOutOfRange { .. }));
    assert!(matches!(
        checked_decimal_sub(Decimal::MIN, Decimal::ONE, "test"),
        Err(crate::Error::NumericValueOutOfRange { .. })
    ));
}
