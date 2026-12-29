use super::*;
use std::str::FromStr;

fn d(s: &str) -> Decimal {
    Decimal::from_str(s).expect("decimal literal")
}

fn binding() -> MaterializedSumBinding {
    MaterializedSumBinding {
        target_collection: "ms_accounts".to_string(),
        target_column: "balance".to_string(),
        join_column: "account_id".to_string(),
        value_expr: nodedb_query::expr::SqlExpr::Column("amount".to_string()),
        declared_primary_key: None,
    }
}

fn row(account: &str, amount: i64) -> nodedb_types::Value {
    nodedb_types::Value::from(serde_json::json!({"account_id": account, "amount": amount}))
}

/// An INSERT credits its target with the row's whole value.
#[test]
fn insert_adds_the_new_rows_value() {
    let new_doc = row("a1", 25);
    let deltas = fold_sum_deltas(
        &binding(),
        &RowImages::Insert { new_doc: &new_doc },
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("fold");
    assert_eq!(
        deltas,
        vec![SumDelta {
            join_value: "a1".to_string(),
            delta: d("25"),
        }]
    );
}

/// A DELETE SUBTRACTS. The old API could not express this at all — it took
/// one document and derived one positive delta — so a deleted row's
/// contribution stayed in the stored total forever.
#[test]
fn delete_subtracts_the_old_rows_value() {
    let old_doc = row("a1", 25);
    let deltas = fold_sum_deltas(
        &binding(),
        &RowImages::Delete { old_doc: &old_doc },
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("fold");
    assert_eq!(
        deltas,
        vec![SumDelta {
            join_value: "a1".to_string(),
            delta: d("-25"),
        }]
    );
}

/// An UPDATE that keeps its join key contributes only the DIFFERENCE.
#[test]
fn update_in_place_contributes_only_the_difference() {
    let old_doc = row("a1", 25);
    let new_doc = row("a1", 40);
    let deltas = fold_sum_deltas(
        &binding(),
        &RowImages::Update {
            old_doc: &old_doc,
            new_doc: &new_doc,
        },
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("fold");
    assert_eq!(
        deltas,
        vec![SumDelta {
            join_value: "a1".to_string(),
            delta: d("15"),
        }]
    );
}

/// The join-key MOVE: two targets, two deltas, opposite signs. Accounting
/// it as a single positive contribution leaves the abandoned target
/// permanently overstated and the new one short.
#[test]
fn update_that_moves_the_join_key_yields_two_opposite_deltas() {
    let old_doc = row("a1", 25);
    let new_doc = row("a2", 40);
    let deltas = fold_sum_deltas(
        &binding(),
        &RowImages::Update {
            old_doc: &old_doc,
            new_doc: &new_doc,
        },
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("fold");

    assert_eq!(deltas.len(), 2, "a move touches exactly two targets");
    assert_ne!(
        deltas[0].join_value, deltas[1].join_value,
        "the two deltas must address DIFFERENT targets"
    );
    assert_eq!(deltas[0].join_value, "a1");
    assert_eq!(
        deltas[0].delta,
        d("-25"),
        "the old target loses the old value"
    );
    assert_eq!(deltas[1].join_value, "a2");
    assert_eq!(
        deltas[1].delta,
        d("40"),
        "the new target gains the new value"
    );
    assert!(
        deltas[0].delta.is_sign_negative() && deltas[1].delta.is_sign_positive(),
        "the signs must be opposite: {deltas:?}"
    );
}

/// A row with no join value does not participate in the binding.
#[test]
fn a_row_without_the_join_column_contributes_nothing() {
    let new_doc = nodedb_types::Value::from(serde_json::json!({"amount": 25}));
    let deltas = fold_sum_deltas(
        &binding(),
        &RowImages::Insert { new_doc: &new_doc },
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("fold");
    assert!(deltas.is_empty());
}

/// Clearing the join column on an UPDATE takes the row's old contribution
/// back off the target it used to belong to.
#[test]
fn clearing_the_join_column_reverses_the_old_contribution() {
    let old_doc = row("a1", 25);
    let new_doc = nodedb_types::Value::from(serde_json::json!({"amount": 25}));
    let deltas = fold_sum_deltas(
        &binding(),
        &RowImages::Update {
            old_doc: &old_doc,
            new_doc: &new_doc,
        },
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("fold");
    assert_eq!(
        deltas,
        vec![SumDelta {
            join_value: "a1".to_string(),
            delta: d("-25"),
        }]
    );
}

#[test]
fn value_to_decimal_integer() {
    assert_eq!(
        value_to_decimal(&nodedb_types::Value::Integer(100)),
        Some(d("100"))
    );
}

#[test]
fn value_to_decimal_float() {
    assert!(value_to_decimal(&nodedb_types::Value::Float(99.5)).is_some());
}

#[test]
fn value_to_decimal_string() {
    assert_eq!(
        value_to_decimal(&nodedb_types::Value::String("1500.75".into())),
        Some(d("1500.75"))
    );
}

#[test]
fn value_to_decimal_decimal() {
    assert_eq!(
        value_to_decimal(&nodedb_types::Value::Decimal(d("123456789012345678.95"))),
        Some(d("123456789012345678.95"))
    );
}

#[test]
fn value_to_decimal_null() {
    assert_eq!(value_to_decimal(&nodedb_types::Value::Null), None);
}

#[test]
fn value_to_decimal_negative() {
    assert_eq!(
        value_to_decimal(&nodedb_types::Value::Integer(-250)),
        Some(d("-250"))
    );
}
