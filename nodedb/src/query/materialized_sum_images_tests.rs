use super::*;
use std::str::FromStr;

fn d(s: &str) -> Decimal {
    Decimal::from_str(s).expect("decimal literal")
}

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

#[test]
fn an_insert_shaped_pair_adds_the_whole_value() {
    let new_doc = row("a1", 25);
    assert_eq!(
        binding_image_deltas(
            &binding(),
            None,
            Some(&new_doc),
            &nodedb_crs::CrsContext::builtin_only()
        )
        .expect("fold"),
        vec![BindingDelta {
            join_value: "a1".to_string(),
            delta: d("25"),
        }]
    );
}

#[test]
fn a_delete_shaped_pair_subtracts_the_whole_value() {
    let old_doc = row("a1", 25);
    assert_eq!(
        binding_image_deltas(
            &binding(),
            Some(&old_doc),
            None,
            &nodedb_crs::CrsContext::builtin_only()
        )
        .expect("fold"),
        vec![BindingDelta {
            join_value: "a1".to_string(),
            delta: d("-25"),
        }]
    );
}

#[test]
fn an_in_place_update_contributes_only_the_difference() {
    let old_doc = row("a1", 25);
    let new_doc = row("a1", 40);
    assert_eq!(
        binding_image_deltas(
            &binding(),
            Some(&old_doc),
            Some(&new_doc),
            &nodedb_crs::CrsContext::builtin_only()
        )
        .expect("fold"),
        vec![BindingDelta {
            join_value: "a1".to_string(),
            delta: d("15"),
        }]
    );
}

/// The join-key MOVE: the abandoned target first, losing the OLD value; the
/// joined target second, gaining the NEW one. Both planes ship one balance
/// write per entry, so the order is part of the contract.
#[test]
fn a_join_key_move_yields_the_old_side_first() {
    let old_doc = row("a1", 25);
    let new_doc = row("a2", 40);
    let deltas = binding_image_deltas(
        &binding(),
        Some(&old_doc),
        Some(&new_doc),
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("fold");
    assert_eq!(
        deltas,
        vec![
            BindingDelta {
                join_value: "a1".to_string(),
                delta: d("-25"),
            },
            BindingDelta {
                join_value: "a2".to_string(),
                delta: d("40"),
            },
        ]
    );
}

#[test]
fn a_row_outside_the_binding_owes_nothing() {
    let new_doc = serde_json::json!({"amount": 25});
    assert!(
        binding_image_deltas(
            &binding(),
            None,
            Some(&new_doc),
            &nodedb_crs::CrsContext::builtin_only()
        )
        .expect("fold")
        .is_empty()
    );
}

#[test]
fn deltas_against_one_target_coalesce() {
    let totals = coalesce_binding_deltas(vec![
        BindingDelta {
            join_value: "a1".to_string(),
            delta: d("25"),
        },
        BindingDelta {
            join_value: "a1".to_string(),
            delta: d("-5"),
        },
        BindingDelta {
            join_value: "a2".to_string(),
            delta: d("7"),
        },
    ])
    .expect("coalesce");
    assert_eq!(
        totals,
        vec![("a1".to_string(), d("20")), ("a2".to_string(), d("7"))]
    );
}

/// A literal assignment produces the post-image the write path stores.
#[test]
fn a_literal_assignment_lands_on_the_post_image() {
    let literal = nodedb_types::json_to_msgpack(&serde_json::json!("a9")).expect("encode");
    let updates = vec![("account_id".to_string(), UpdateValue::Literal(literal))];
    let post = apply_update_assignments(
        &row("a1", 25),
        &updates,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("assign");
    assert_eq!(post.get("account_id").and_then(|v| v.as_str()), Some("a9"));
    assert_eq!(post.get("amount").and_then(|v| v.as_i64()), Some(25));
}

/// Assignments are evaluated against the PRE-image, so two assignments in
/// one statement do not observe each other.
#[test]
fn expression_assignments_read_the_pre_image() {
    let updates = vec![
        (
            "amount".to_string(),
            UpdateValue::Expr(nodedb_query::expr::SqlExpr::Column(
                "account_id".to_string(),
            )),
        ),
        (
            "account_id".to_string(),
            UpdateValue::Expr(nodedb_query::expr::SqlExpr::Column("amount".to_string())),
        ),
    ];
    let post = apply_update_assignments(
        &row("a1", 25),
        &updates,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("assign");
    assert_eq!(post.get("amount").and_then(|v| v.as_str()), Some("a1"));
    assert_eq!(post.get("account_id").and_then(|v| v.as_i64()), Some(25));
}

/// A statement with no assignments rewrites nothing — the shape a whole-row
/// PUT and a DELETE both take.
#[test]
fn no_assignments_leaves_the_document_alone() {
    let doc = row("a1", 25);
    assert_eq!(
        apply_update_assignments(&doc, &[], &nodedb_crs::CrsContext::builtin_only())
            .expect("assign"),
        doc
    );
}

/// `SET col = EXCLUDED.col` resolves against the SUBMITTED body.
///
/// Without it the post-image's value column is NULL, which folds to zero:
/// the target loses the row's whole old contribution instead of gaining the
/// difference between the stored row and the merged one.
#[test]
fn a_conflict_assignment_reads_the_submitted_body() {
    let updates = vec![(
        "amount".to_string(),
        UpdateValue::Expr(nodedb_query::expr::SqlExpr::ExcludedColumn(
            "amount".to_string(),
        )),
    )];
    let post = apply_conflict_assignments(
        &row("a1", 25),
        &row("a1", 60),
        &updates,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("conflict assign");
    assert_eq!(post.get("amount").and_then(|v| v.as_i64()), Some(60));
    assert_eq!(
        binding_image_deltas(
            &binding(),
            Some(&row("a1", 25)),
            Some(&post),
            &nodedb_crs::CrsContext::builtin_only()
        )
        .expect("fold"),
        vec![BindingDelta {
            join_value: "a1".to_string(),
            delta: d("35"),
        }]
    );
}

/// A conflict assignment still reads the STORED row for a plain column
/// reference, so `SET amount = amount + EXCLUDED.amount` accumulates.
#[test]
fn a_conflict_assignment_still_reads_the_stored_row() {
    let updates = vec![(
        "amount".to_string(),
        UpdateValue::Expr(nodedb_query::expr::SqlExpr::BinaryOp {
            left: Box::new(nodedb_query::expr::SqlExpr::Column("amount".to_string())),
            op: nodedb_query::expr::BinaryOp::Add,
            right: Box::new(nodedb_query::expr::SqlExpr::ExcludedColumn(
                "amount".to_string(),
            )),
        }),
    )];
    let post = apply_conflict_assignments(
        &row("a1", 25),
        &row("a1", 60),
        &updates,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("conflict assign");
    assert_eq!(post.get("amount").and_then(|v| v.as_i64()), Some(85));
}

/// An UPSERT with NO conflict assignments merges the submitted body over the
/// stored row: the columns it carries win, the ones it omits are kept.
///
/// Treating it as "no assignments, so nothing changed" would settle a zero
/// delta for a statement that did move the row's value.
#[test]
fn a_conflict_branch_without_assignments_overlays_the_body() {
    let stored = serde_json::json!({"account_id": "a1", "amount": 25, "memo": "kept"});
    let submitted = serde_json::json!({"account_id": "a1", "amount": 60});
    let post = apply_conflict_assignments(
        &stored,
        &submitted,
        &[],
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("conflict merge");
    assert_eq!(post.get("amount").and_then(|v| v.as_i64()), Some(60));
    assert_eq!(
        post.get("memo").and_then(|v| v.as_str()),
        Some("kept"),
        "a column the body omits survives the merge"
    );
}

/// A conflict branch that rewrites the join column moves the row between two
/// targets, and the value it moves comes off the submitted body.
#[test]
fn a_conflict_assignment_can_move_the_join_key() {
    let updates = vec![
        (
            "account_id".to_string(),
            UpdateValue::Expr(nodedb_query::expr::SqlExpr::ExcludedColumn(
                "account_id".to_string(),
            )),
        ),
        (
            "amount".to_string(),
            UpdateValue::Expr(nodedb_query::expr::SqlExpr::ExcludedColumn(
                "amount".to_string(),
            )),
        ),
    ];
    let stored = row("a1", 25);
    let post = apply_conflict_assignments(
        &stored,
        &row("a2", 60),
        &updates,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("conflict assign");
    assert_eq!(
        binding_image_deltas(
            &binding(),
            Some(&stored),
            Some(&post),
            &nodedb_crs::CrsContext::builtin_only()
        )
        .expect("fold"),
        vec![
            BindingDelta {
                join_value: "a1".to_string(),
                delta: d("-25"),
            },
            BindingDelta {
                join_value: "a2".to_string(),
                delta: d("60"),
            },
        ]
    );
}

#[test]
fn typed_decimal_update_and_conflict_assignments_keep_exact_delta() {
    use std::collections::HashMap;

    let old_amount = d("123456789012345678.95");
    let step = d("0.05");
    let mut fields = HashMap::new();
    fields.insert(
        "account_id".to_string(),
        nodedb_types::Value::String("a1".to_string()),
    );
    fields.insert(
        "amount".to_string(),
        nodedb_types::Value::Decimal(old_amount),
    );
    let stored = nodedb_types::Value::Object(fields);

    let updates = vec![(
        "amount".to_string(),
        UpdateValue::Expr(nodedb_query::expr::SqlExpr::BinaryOp {
            left: Box::new(nodedb_query::expr::SqlExpr::Column("amount".to_string())),
            op: nodedb_query::expr::BinaryOp::Add,
            right: Box::new(nodedb_query::expr::SqlExpr::Literal(
                nodedb_types::Value::Decimal(step),
            )),
        }),
    )];
    let crs = nodedb_crs::CrsContext::builtin_only();
    let post = apply_update_assignments_value(&stored, &updates, &crs).expect("assign");
    let deltas =
        binding_image_deltas_value(&binding(), Some(&stored), Some(&post), &crs).expect("fold");
    assert_eq!(
        deltas,
        vec![BindingDelta {
            join_value: "a1".to_string(),
            delta: d("0.05"),
        }]
    );

    let submitted = nodedb_types::Value::Object(HashMap::new());
    let conflict_post =
        apply_conflict_assignments_value(&stored, &submitted, &updates, &crs).expect("conflict");
    let conflict_deltas =
        binding_image_deltas_value(&binding(), Some(&stored), Some(&conflict_post), &crs)
            .expect("conflict fold");
    assert_eq!(
        conflict_deltas,
        vec![BindingDelta {
            join_value: "a1".to_string(),
            delta: d("0.05"),
        }]
    );
}
