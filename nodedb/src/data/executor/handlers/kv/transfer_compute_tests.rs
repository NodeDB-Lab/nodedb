use super::*;

fn doc(field: &str, value: f64) -> Vec<u8> {
    nodedb_types::json_to_msgpack(&serde_json::json!({ field: value })).unwrap()
}

fn text_doc(field: &str, value: &str) -> Vec<u8> {
    nodedb_types::json_to_msgpack(&serde_json::json!({ field: value })).unwrap()
}

fn float(v: f64) -> TransferAmount {
    TransferAmount::Float(v)
}

fn dec(text: &str) -> Decimal {
    text.parse().expect("test decimal parses")
}

fn exact(text: &str) -> TransferAmount {
    TransferAmount::Decimal(dec(text))
}

fn decimal_10_2() -> [DeclaredColumn; 1] {
    [DeclaredColumn::from_declared("balance", "DECIMAL(10,2)").expect("decimal")]
}

/// The stored cell of `field`.
fn stored(body: &[u8], field: &str) -> Value {
    let (row, _) = kv_body_to_row(body).expect("decode body");
    row.get(field).cloned().expect("field present")
}

#[test]
fn transfer_moves_balance_between_existing_docs() {
    let source = doc("balance", 100.0);
    let dest = doc("balance", 10.0);
    let result = compute_transfer(&source, Some(&dest), "balance", float(30.0), &[]).unwrap();
    assert_eq!(result.source_balance_after, TransferNumber::Float(70.0));
    assert_eq!(result.dest_balance_after, TransferNumber::Float(40.0));
}

/// A credit that takes a declared `SMALLINT` balance past its width
/// refuses the whole transfer.
#[test]
fn transfer_past_a_declared_width_is_refused() {
    let declared = [DeclaredColumn::from_declared("balance", "SMALLINT").expect("smallint")];
    let source = doc("balance", 100.0);
    let dest = doc("balance", 32700.0);
    let err = compute_transfer(&source, Some(&dest), "balance", float(100.0), &declared)
        .expect_err("credit past smallint");
    assert!(
        matches!(
            err,
            TransferError::Declared(crate::Error::NumericValueOutOfRange { .. })
        ),
        "{err:?}"
    );

    let fits = compute_transfer(&source, Some(&dest), "balance", float(50.0), &declared)
        .expect("credit fits smallint");
    assert_eq!(
        extract_numeric_field(&fits.new_dest, "balance"),
        Some(32750.0)
    );
}

#[test]
fn transfer_creates_dest_when_absent() {
    let source = doc("balance", 100.0);
    let result = compute_transfer(&source, None, "balance", float(30.0), &[]).unwrap();
    assert_eq!(result.dest_balance_after, TransferNumber::Float(30.0));
    assert_eq!(
        extract_numeric_field(&result.new_dest, "balance"),
        Some(30.0)
    );
}

#[test]
fn transfer_rejects_insufficient_balance() {
    let source = doc("balance", 10.0);
    let err = compute_transfer(&source, None, "balance", float(30.0), &[]);
    assert!(matches!(
        err,
        Err(TransferError::InsufficientBalance { .. })
    ));
}

#[test]
fn transfer_rejects_a_bare_value_destination() {
    // A raw body (the single-`value` form, RESP `SET`) is not a hash:
    // never treated as a zero balance and re-encoded as a map.
    let source = doc("balance", 100.0);
    let err = compute_transfer(&source, Some(b"5"), "balance", float(30.0), &[]);
    assert!(
        matches!(err, Err(TransferError::TypeMismatch(_))),
        "{err:?}"
    );
}

#[test]
fn transfer_rejects_a_bare_value_source() {
    let err = compute_transfer(b"100", None, "balance", float(30.0), &[]);
    assert!(
        matches!(err, Err(TransferError::TypeMismatch(_))),
        "{err:?}"
    );
}

#[test]
fn transfer_rejects_non_numeric_destination_field() {
    let source = doc("balance", 100.0);
    let dest = text_doc("balance", "abc");
    let err = compute_transfer(&source, Some(&dest), "balance", float(30.0), &[]);
    assert!(
        matches!(err, Err(TransferError::TypeMismatch(_))),
        "{err:?}"
    );
}

#[test]
fn transfer_rejects_non_numeric_field() {
    let source = text_doc("balance", "abc");
    let err = compute_transfer(&source, None, "balance", float(30.0), &[]);
    assert!(matches!(err, Err(TransferError::TypeMismatch(_))));
}

/// A `DECIMAL(10,2)` balance moves by the exact amount and is stored as
/// a typed decimal.
#[test]
fn decimal_transfer_is_exact() {
    let source = text_doc("balance", "100.00");
    let dest = text_doc("balance", "5.25");
    let result = compute_transfer(
        &source,
        Some(&dest),
        "balance",
        exact("30.10"),
        &decimal_10_2(),
    )
    .expect("decimal transfer");
    assert_eq!(
        stored(&result.new_source, "balance"),
        Value::Decimal(dec("69.90"))
    );
    assert_eq!(
        stored(&result.new_dest, "balance"),
        Value::Decimal(dec("35.35"))
    );
    assert_eq!(result.amount, TransferNumber::Decimal(dec("30.10")));
    assert_eq!(
        result.source_balance_after,
        TransferNumber::Decimal(dec("69.90"))
    );
    assert_eq!(
        result.dest_balance_after,
        TransferNumber::Decimal(dec("35.35"))
    );
}

/// Each balance rounds to the declared scale, half away from zero.
#[test]
fn decimal_transfer_rounds_each_balance_to_its_scale() {
    let source = text_doc("balance", "100.00");
    let dest = text_doc("balance", "5.25");
    let result = compute_transfer(
        &source,
        Some(&dest),
        "balance",
        exact("0.005"),
        &decimal_10_2(),
    )
    .expect("decimal transfer");
    assert_eq!(
        stored(&result.new_source, "balance"),
        Value::Decimal(dec("100.00"))
    );
    assert_eq!(
        stored(&result.new_dest, "balance"),
        Value::Decimal(dec("5.26"))
    );
    assert_eq!(
        result.dest_balance_after,
        TransferNumber::Decimal(dec("5.26"))
    );
}

/// A credit past `DECIMAL(10,2)` is refused with `22003`.
#[test]
fn decimal_credit_past_the_precision_is_refused() {
    let source = text_doc("balance", "100.00");
    let dest = text_doc("balance", "99999999.99");
    let err = compute_transfer(&source, Some(&dest), "balance", exact("1"), &decimal_10_2())
        .expect_err("credit past precision");
    assert!(
        matches!(
            err,
            TransferError::Declared(crate::Error::NumericValueOutOfRange { .. })
        ),
        "{err:?}"
    );
}

/// The balance check compares exact decimals.
#[test]
fn decimal_balance_check_is_exact() {
    let source = text_doc("balance", "0.10");
    let err = compute_transfer(&source, None, "balance", exact("0.11"), &decimal_10_2())
        .expect_err("0.10 does not cover 0.11");
    assert!(
        matches!(
            err,
            TransferError::InsufficientBalance {
                have: TransferNumber::Decimal(_),
                need: TransferNumber::Decimal(_),
            }
        ),
        "{err:?}"
    );
    let all = compute_transfer(&source, None, "balance", exact("0.10"), &decimal_10_2())
        .expect("0.10 covers 0.10");
    assert_eq!(
        stored(&all.new_source, "balance"),
        Value::Decimal(dec("0.00"))
    );
    assert_eq!(
        stored(&all.new_dest, "balance"),
        Value::Decimal(dec("0.10"))
    );
}

/// An integer amount moves a decimal balance. A float amount converts
/// through its literal text.
#[test]
fn integer_and_float_amounts_move_a_declared_decimal() {
    let source = text_doc("balance", "10.50");
    let int = compute_transfer(&source, None, "balance", exact("3"), &decimal_10_2())
        .expect("integer amount");
    assert_eq!(
        stored(&int.new_source, "balance"),
        Value::Decimal(dec("7.50"))
    );
    let tenth = compute_transfer(&source, None, "balance", float(0.1), &decimal_10_2())
        .expect("float amount");
    assert_eq!(
        stored(&tenth.new_source, "balance"),
        Value::Decimal(dec("10.40"))
    );
}

/// A plain `DECIMAL` field is not declared. The planner's decimal amount
/// still moves it exactly.
#[test]
fn decimal_amount_moves_a_plain_decimal_field() {
    let source = text_doc("balance", "1.5");
    let result =
        compute_transfer(&source, None, "balance", exact("0.25"), &[]).expect("plain decimal");
    assert_eq!(
        stored(&result.new_source, "balance"),
        Value::Decimal(dec("1.25"))
    );
    assert_eq!(
        stored(&result.new_dest, "balance"),
        Value::Decimal(dec("0.25"))
    );
}

#[test]
fn decimal_amount_refuses_non_numeric_text() {
    let source = text_doc("balance", "abc");
    let err = compute_transfer(&source, None, "balance", exact("1"), &[]);
    assert!(
        matches!(err, Err(TransferError::TypeMismatch(_))),
        "{err:?}"
    );
}
