// SPDX-License-Identifier: BUSL-1.1

use nodedb_crs::CrsContext;
use nodedb_physical::physical_plan::UpdateValue;
use nodedb_physical::physical_plan::document::merge_types::{
    MergeActionOp, MergeClauseKind as MergeClauseKindOp, MergeClauseOp,
};
use nodedb_query::expr::{BinaryOp, SqlExpr};
use nodedb_query::scan_filter::{FilterOp, ScanFilter};
use nodedb_types::Value;

use super::classify_merge_insert_row;
use crate::data::executor::handlers::merge_helpers::{build_merged, find_arm};

fn encode_filters(filters: Vec<ScanFilter>) -> Vec<u8> {
    zerompk::to_msgpack_vec(&filters).expect("encode scan filters")
}

#[test]
fn not_matched_predicate_reads_qualified_source_columns() {
    let clauses = vec![MergeClauseOp {
        kind: MergeClauseKindOp::NotMatched,
        extra_predicate: encode_filters(vec![ScanFilter {
            field: "s.n".into(),
            op: FilterOp::IsNotNull,
            value: Value::Null,
            clauses: Vec::new(),
            expr: None,
        }]),
        action: MergeActionOp::Insert {
            columns: vec!["id".into(), "n".into()],
            values: vec![
                UpdateValue::Expr(SqlExpr::Column("s.id".into())),
                UpdateValue::Expr(SqlExpr::Column("s.n".into())),
            ],
        },
    }];
    let crs = CrsContext::builtin_only();

    let present = Value::from(serde_json::json!({"id": "f", "n": 60}));
    let inserted = classify_merge_insert_row(&clauses, "s", &crs, 0, &present)
        .expect("classify non-null source row");
    assert!(
        inserted.is_some(),
        "source row with non-null s.n must insert"
    );

    let missing = Value::from(serde_json::json!({"id": "g", "n": null}));
    let skipped = classify_merge_insert_row(&clauses, "s", &crs, 1, &missing)
        .expect("classify null source row");
    assert!(
        skipped.is_none(),
        "source row with null s.n must not insert"
    );
}

#[test]
fn matched_expr_predicate_distinguishes_target_and_source_columns() {
    let predicate = SqlExpr::BinaryOp {
        left: Box::new(SqlExpr::Function {
            name: "coalesce".into(),
            args: vec![
                SqlExpr::Column("n".into()),
                SqlExpr::Literal(Value::Integer(0)),
            ],
        }),
        op: BinaryOp::Lt,
        right: Box::new(SqlExpr::Function {
            name: "coalesce".into(),
            args: vec![
                SqlExpr::Column("s.n".into()),
                SqlExpr::Literal(Value::Integer(0)),
            ],
        }),
    };
    let clauses = vec![MergeClauseOp {
        kind: MergeClauseKindOp::Matched,
        extra_predicate: encode_filters(vec![ScanFilter {
            field: String::new(),
            op: FilterOp::Expr,
            value: Value::Null,
            clauses: Vec::new(),
            expr: Some(predicate),
        }]),
        action: MergeActionOp::Delete,
    }];
    let crs = CrsContext::builtin_only();

    let ctx_lt = build_merged(
        &Value::from(serde_json::json!({"id": "a", "n": 1})),
        &Value::from(serde_json::json!({"id": "a", "n": 10})),
        "s",
    );
    assert!(
        find_arm(&clauses, MergeClauseKindOp::Matched, &ctx_lt, &crs)
            .expect("eval matched")
            .is_some()
    );

    let ctx_null = build_merged(
        &Value::from(serde_json::json!({"id": "d", "n": null})),
        &Value::from(serde_json::json!({"id": "d", "n": 40})),
        "s",
    );
    assert!(
        find_arm(&clauses, MergeClauseKindOp::Matched, &ctx_null, &crs)
            .expect("eval matched null")
            .is_some()
    );

    let ctx_gt = build_merged(
        &Value::from(serde_json::json!({"id": "b", "n": 2})),
        &Value::from(serde_json::json!({"id": "b", "n": 0})),
        "s",
    );
    assert!(
        find_arm(&clauses, MergeClauseKindOp::Matched, &ctx_gt, &crs)
            .expect("eval unmatched predicate")
            .is_none()
    );
}

/// A decimal and an instant keep their type in the merged row, so an
/// assignment computes on them. As JSON text they computed NULL.
#[test]
fn an_assignment_computes_on_the_stored_types() {
    use crate::data::executor::handlers::merge_helpers::build_update_doc;
    let decimal = |text: &str| Value::Decimal(text.parse().expect("decimal"));
    let row = |amount: &str| Value::Object([("amount".to_string(), decimal(amount))].into());
    let times = |left: &str| {
        UpdateValue::Expr(SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Column(left.into())),
            op: BinaryOp::Mul,
            right: Box::new(SqlExpr::Literal(decimal("1.10"))),
        })
    };
    let crs = CrsContext::builtin_only();
    for (column, expected) in [("amount", "13.3760"), ("s.amount", "1.6500")] {
        let updated = build_update_doc(
            "t",
            &row("12.16"),
            &row("1.50"),
            "s",
            &[("amount".to_string(), times(column))],
            None,
            &crs,
        )
        .expect("update");
        assert_eq!(updated.get("amount"), Some(&decimal(expected)), "{column}");
    }
}
