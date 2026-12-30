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

#[test]
fn typed_scalar_join_keys_match_pk_string_rendering() {
    use nodedb_types::{NdbDateTime, NdbDuration, Value};
    use std::collections::HashMap;

    let ts = NdbDateTime::parse("2024-01-01T02:00:00").expect("ts");
    let dur = NdbDuration::from_micros(3_600_000_000);
    let uuid = "11111111-1111-4111-8111-111111111111";
    let docs = vec![
        Value::Object(HashMap::from([
            (
                "account_id".into(),
                Value::Decimal(Decimal::from_str("12.50").expect("dec")),
            ),
            ("amount".into(), Value::Integer(10)),
        ])),
        Value::Object(HashMap::from([
            ("account_id".into(), Value::NaiveDateTime(ts)),
            ("amount".into(), Value::Integer(20)),
        ])),
        Value::Object(HashMap::from([
            ("account_id".into(), Value::Duration(dur)),
            ("amount".into(), Value::Integer(30)),
        ])),
        Value::Object(HashMap::from([
            ("account_id".into(), Value::Uuid(uuid.into())),
            ("amount".into(), Value::Integer(40)),
        ])),
        Value::Object(HashMap::from([
            ("account_id".into(), Value::Float(f64::NAN)),
            ("amount".into(), Value::Integer(99)),
        ])),
    ];
    let deltas =
        binding_insert_deltas_value(&binding(), &docs, &nodedb_crs::CrsContext::builtin_only())
            .expect("fold typed keys");
    assert_eq!(
        deltas,
        vec![
            ("12.5".to_string(), Decimal::from(10)),
            ("2024-01-01T02:00:00.000000Z".to_string(), Decimal::from(20)),
            ("01:00:00".to_string(), Decimal::from(30)),
            (uuid.to_string(), Decimal::from(40)),
        ]
    );
}
