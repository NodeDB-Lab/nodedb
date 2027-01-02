use super::*;
use std::str::FromStr;

fn d(s: &str) -> Decimal {
    Decimal::from_str(s).unwrap()
}

fn test_def() -> BalancedDef {
    BalancedDef {
        group_key_column: "journal_id".into(),
        entry_type_column: "entry_type".into(),
        debit_value: "DEBIT".into(),
        credit_value: "CREDIT".into(),
        amount_column: "amount".into(),
    }
}

#[test]
fn balanced_passes() {
    let entries = vec![
        BalancedEntry {
            group_key: "j-001".into(),
            entry_type: "DEBIT".into(),
            amount: d("100.00"),
        },
        BalancedEntry {
            group_key: "j-001".into(),
            entry_type: "CREDIT".into(),
            amount: d("100.00"),
        },
    ];
    assert!(check_balanced("ledger", &test_def(), &entries).is_ok());
}

#[test]
fn unbalanced_fails() {
    let entries = vec![
        BalancedEntry {
            group_key: "j-001".into(),
            entry_type: "DEBIT".into(),
            amount: d("100.00"),
        },
        BalancedEntry {
            group_key: "j-001".into(),
            entry_type: "CREDIT".into(),
            amount: d("99.99"),
        },
    ];
    let result = check_balanced("ledger", &test_def(), &entries);
    assert!(result.is_err());
}

#[test]
fn multiple_groups_independent() {
    let entries = vec![
        // Group j-001: balanced
        BalancedEntry {
            group_key: "j-001".into(),
            entry_type: "DEBIT".into(),
            amount: d("50.00"),
        },
        BalancedEntry {
            group_key: "j-001".into(),
            entry_type: "CREDIT".into(),
            amount: d("50.00"),
        },
        // Group j-002: unbalanced
        BalancedEntry {
            group_key: "j-002".into(),
            entry_type: "DEBIT".into(),
            amount: d("200.00"),
        },
        BalancedEntry {
            group_key: "j-002".into(),
            entry_type: "CREDIT".into(),
            amount: d("150.00"),
        },
    ];
    assert!(check_balanced("ledger", &test_def(), &entries).is_err());
}

/// With several unbalanced groups, the refusal names the group whose key
/// sorts first by bytes, whatever order the entries came in.
#[test]
fn violation_names_the_first_group_in_key_order() {
    let unbalanced = |group_key: &str| BalancedEntry {
        group_key: group_key.into(),
        entry_type: "DEBIT".into(),
        amount: d("10.00"),
    };
    let keys = ["j-9", "j-10", "J-3", "j-2", "a", "j-1"];
    for rotation in 0..keys.len() {
        let mut order = keys.to_vec();
        order.rotate_left(rotation);
        let entries: Vec<_> = order.iter().map(|key| unbalanced(key)).collect();
        let error =
            check_balanced("ledger", &test_def(), &entries).expect_err("every group is unbalanced");
        let crate::Error::BalanceViolation { detail, .. } = error else {
            panic!("expected a balance violation, got {error:?}");
        };
        assert_eq!(
            detail, "group 'J-3': debits 10.00 != credits 0",
            "{order:?}"
        );
    }
}

#[test]
fn group_violation_matches_only_an_unbalanced_group() {
    assert!(group_violation("ledger", "j-1", d("5"), d("5")).is_none());
    let error = group_violation("ledger", "j-1", d("5"), d("4")).expect("unbalanced");
    assert!(matches!(
        error,
        crate::Error::BalanceViolation { ref collection, .. } if collection == "ledger"
    ));
}

#[test]
fn multi_line_journal() {
    let entries = vec![
        BalancedEntry {
            group_key: "j-001".into(),
            entry_type: "DEBIT".into(),
            amount: d("1000.00"),
        },
        BalancedEntry {
            group_key: "j-001".into(),
            entry_type: "CREDIT".into(),
            amount: d("800.00"),
        },
        BalancedEntry {
            group_key: "j-001".into(),
            entry_type: "CREDIT".into(),
            amount: d("200.00"),
        },
    ];
    assert!(check_balanced("ledger", &test_def(), &entries).is_ok());
}

#[test]
fn empty_entries_ok() {
    assert!(check_balanced("ledger", &test_def(), &[]).is_ok());
}

#[test]
fn read_entry_from_typed_float_amount() {
    let doc = nodedb_types::Value::from(serde_json::json!({
        "journal_id": "j-001",
        "entry_type": "DEBIT",
        "amount": 100.50,
        "account_id": "cash"
    }));
    let entry = read_entry(&test_def(), &doc).unwrap().unwrap();
    assert_eq!(entry.group_key, "j-001");
    assert_eq!(entry.entry_type, "DEBIT");
    // f64 conversion: 100.50 → Decimal
    assert!(entry.amount > d("100.49") && entry.amount < d("100.51"));
}

#[test]
fn read_entry_string_amount() {
    let doc = nodedb_types::Value::from(serde_json::json!({
        "journal_id": "j-002",
        "entry_type": "CREDIT",
        "amount": "250.75"
    }));
    let entry = read_entry(&test_def(), &doc).unwrap().unwrap();
    assert_eq!(entry.amount, d("250.75"));
}

#[test]
fn read_entry_missing_field() {
    let doc = nodedb_types::Value::from(serde_json::json!({"journal_id": "j-001"}));
    assert!(read_entry(&test_def(), &doc).unwrap().is_none());
}

fn leg(entry_type: &str, amount: &str) -> nodedb_types::Value {
    nodedb_types::Value::from(serde_json::json!({
        "journal_id": "j-001",
        "entry_type": entry_type,
        "amount": amount,
    }))
}

#[test]
fn read_entry_handles_integer_uuid_and_decimal() {
    use std::collections::HashMap;
    let uuid = "11111111-1111-4111-8111-111111111111";
    let int_row = nodedb_types::Value::Object(HashMap::from([
        ("journal_id".into(), nodedb_types::Value::Integer(101)),
        (
            "entry_type".into(),
            nodedb_types::Value::String("DEBIT".into()),
        ),
        (
            "amount".into(),
            nodedb_types::Value::Decimal(d("123456789012345678.95")),
        ),
    ]));
    let e_int = read_entry(&test_def(), &int_row)
        .expect("readable")
        .expect("integer group key");
    assert_eq!(e_int.group_key, "101");
    assert_eq!(e_int.amount, d("123456789012345678.95"));

    let uuid_row = nodedb_types::Value::Object(HashMap::from([
        ("journal_id".into(), nodedb_types::Value::Uuid(uuid.into())),
        (
            "entry_type".into(),
            nodedb_types::Value::String("CREDIT".into()),
        ),
        ("amount".into(), nodedb_types::Value::Decimal(d("50.25"))),
    ]));
    let e_uuid = read_entry(&test_def(), &uuid_row)
        .expect("readable")
        .expect("uuid group key");
    assert_eq!(e_uuid.group_key, uuid);
    assert_eq!(e_uuid.amount, d("50.25"));

    // DECIMAL, TIMESTAMP, TIMESTAMPTZ, DURATION, and BYTEA group keys use
    // `index_value_text`, so none fail open and `10.00` matches `10`.
    let ts = nodedb_types::NdbDateTime::parse("2024-01-01T02:00:00").expect("ts");
    let tstz = nodedb_types::NdbDateTime::parse("2024-01-01T02:00:00Z").expect("tstz");
    let dur = nodedb_types::NdbDuration::from_micros(3_600_000_000);
    for (key_val, expected_key) in [
        (nodedb_types::Value::Decimal(d("10.00")), "10"),
        (nodedb_types::Value::Decimal(d("10.50")), "10.5"),
        (
            nodedb_types::Value::NaiveDateTime(ts),
            "2024-01-01T02:00:00.000000Z",
        ),
        (
            nodedb_types::Value::DateTime(tstz),
            "2024-01-01T02:00:00.000000Z",
        ),
        (nodedb_types::Value::Duration(dur), "01:00:00"),
        (nodedb_types::Value::Bytes(vec![0xde, 0xad]), "3q0"),
    ] {
        let row = nodedb_types::Value::Object(HashMap::from([
            ("journal_id".into(), key_val.clone()),
            (
                "entry_type".into(),
                nodedb_types::Value::String("DEBIT".into()),
            ),
            ("amount".into(), nodedb_types::Value::Decimal(d("25.00"))),
        ]));
        let entry = read_entry(&test_def(), &row)
            .expect("readable")
            .unwrap_or_else(|| panic!("group key {key_val:?} must not fail open"));
        assert_eq!(entry.group_key, expected_key, "{key_val:?}");
    }
}

#[test]
fn insert_contributes_positive() {
    let doc = leg("DEBIT", "100.00");
    let entries =
        entries_for("ledger", &test_def(), &RowImages::Insert { new_doc: &doc }).expect("readable");
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].amount, d("100.00"));
}

#[test]
fn delete_contributes_negative() {
    let doc = leg("DEBIT", "100.00");
    let entries =
        entries_for("ledger", &test_def(), &RowImages::Delete { old_doc: &doc }).expect("readable");
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].amount, d("-100.00"));
}

#[test]
fn update_contributes_both_legs() {
    let old_doc = leg("DEBIT", "100.00");
    let new_doc = leg("DEBIT", "140.00");
    let entries = entries_for(
        "ledger",
        &test_def(),
        &RowImages::Update {
            old_doc: &old_doc,
            new_doc: &new_doc,
        },
    )
    .expect("readable");
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].amount, d("-100.00"));
    assert_eq!(entries[1].amount, d("140.00"));
}

/// Deleting one leg of a balanced journal leaves the other behind, so the
/// boundary's net effect is unbalanced and must be refused. Before the
/// signed entries this was the hole: a delete contributed nothing at all.
#[test]
fn deleting_one_leg_is_refused() {
    let debit = leg("DEBIT", "100.00");
    let entries = entries_for(
        "ledger",
        &test_def(),
        &RowImages::Delete { old_doc: &debit },
    )
    .expect("readable");
    assert!(check_balanced("ledger", &test_def(), &entries).is_err());
}

/// Deleting a whole journal nets to zero and is allowed.
#[test]
fn deleting_both_legs_is_allowed() {
    let debit = leg("DEBIT", "100.00");
    let credit = leg("CREDIT", "100.00");
    let def = test_def();
    let mut entries =
        entries_for("ledger", &def, &RowImages::Delete { old_doc: &debit }).expect("readable");
    entries.extend(
        entries_for("ledger", &def, &RowImages::Delete { old_doc: &credit }).expect("readable"),
    );
    assert!(check_balanced("ledger", &def, &entries).is_ok());
}

/// An UPDATE that moves one leg's amount unbalances the group, even though
/// the row count did not change.
#[test]
fn update_that_unbalances_is_refused() {
    let old_doc = leg("DEBIT", "100.00");
    let new_doc = leg("DEBIT", "140.00");
    let def = test_def();
    let entries = entries_for(
        "ledger",
        &def,
        &RowImages::Update {
            old_doc: &old_doc,
            new_doc: &new_doc,
        },
    )
    .expect("readable");
    assert!(check_balanced("ledger", &def, &entries).is_err());
}

/// An UPDATE that leaves the balanced columns alone nets to zero.
#[test]
fn update_that_preserves_amount_is_allowed() {
    let old_doc = leg("DEBIT", "100.00");
    let new_doc = leg("DEBIT", "100.00");
    let def = test_def();
    let entries = entries_for(
        "ledger",
        &def,
        &RowImages::Update {
            old_doc: &old_doc,
            new_doc: &new_doc,
        },
    )
    .expect("readable");
    assert!(check_balanced("ledger", &def, &entries).is_ok());
}

#[test]
fn a_group_sum_out_of_range_is_refused() {
    let leg = |entry_type: &str| BalancedEntry {
        group_key: "j-1".into(),
        entry_type: entry_type.into(),
        amount: Decimal::MAX,
    };
    for side in ["DEBIT", "CREDIT"] {
        let error = check_balanced("ledger", &test_def(), &[leg(side), leg(side)])
            .expect_err("the sum is out of range");
        assert!(matches!(error, crate::Error::NumericValueOutOfRange { .. }));
    }
}

/// An entry type is compared by its text, so the number `1` is the debit `1`.
/// A leg whose amount is no number has no weight, and the write is refused.
/// A stored row like that can still be removed.
#[test]
fn a_leg_the_definition_cannot_read_is_refused() {
    let def = BalancedDef {
        debit_value: "1".into(),
        credit_value: "2".into(),
        ..test_def()
    };
    let row = |amount: serde_json::Value| {
        nodedb_types::Value::from(serde_json::json!({
            "journal_id": "j",
            "entry_type": 1,
            "amount": amount,
        }))
    };
    let readable = row(serde_json::json!(50));
    let entries =
        entries_for("ledger", &def, &RowImages::Insert { new_doc: &readable }).expect("readable");
    assert!(check_balanced("ledger", &def, &entries).is_err());

    let unreadable = row(serde_json::json!("fifty"));
    assert!(matches!(
        entries_for("ledger", &def, &RowImages::Insert { new_doc: &unreadable }),
        Err(crate::Error::BalanceViolation { detail, .. })
            if detail == "column 'amount' of a debit or credit row holds fifty, which is no number"
    ));
    let removed = entries_for(
        "ledger",
        &def,
        &RowImages::Delete {
            old_doc: &unreadable,
        },
    )
    .expect("a stored row can be removed");
    assert!(removed.is_empty());
}
