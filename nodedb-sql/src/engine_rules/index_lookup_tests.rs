// SPDX-License-Identifier: Apache-2.0

use super::*;

fn ready_index(field: &str) -> IndexSpec {
    IndexSpec {
        name: format!("idx_{field}"),
        field: format!("$.{field}"),
        unique: false,
        case_insensitive: false,
        state: IndexState::Ready,
        predicate: None,
    }
}

#[test]
fn null_equality_does_not_drive_index_lookup() {
    let indexes = [ready_index("email"), ready_index("tag")];

    let cmp_null = [Filter {
        expr: FilterExpr::Comparison {
            field: "email".into(),
            op: CompareOp::Eq,
            value: SqlValue::Null,
        },
    }];
    assert!(find_indexed_equality(&cmp_null, &indexes).is_none());

    let expr_null = [Filter {
        expr: FilterExpr::Expr(SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Column {
                table: None,
                name: "email".into(),
            }),
            op: BinaryOp::Eq,
            right: Box::new(SqlExpr::Literal(SqlValue::Null)),
        }),
    }];
    assert!(find_indexed_equality(&expr_null, &indexes).is_none());

    // Sibling non-NULL indexed equality still drives lookup with `email = NULL` kept residual.
    let mixed = [Filter {
        expr: FilterExpr::Expr(SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Column {
                    table: None,
                    name: "email".into(),
                }),
                op: BinaryOp::Eq,
                right: Box::new(SqlExpr::Literal(SqlValue::Null)),
            }),
            op: BinaryOp::And,
            right: Box::new(SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Column {
                    table: None,
                    name: "tag".into(),
                }),
                op: BinaryOp::Eq,
                right: Box::new(SqlExpr::Literal(SqlValue::String("vip".into()))),
            }),
        }),
    }];
    let hit = find_indexed_equality(&mixed, &indexes).expect("tag equality remains usable");
    assert_eq!(hit.index.field, "$.tag");
    assert_eq!(hit.value, SqlValue::String("vip".into()));
    assert!(hit.residual.is_some());
    assert!(hit.others.is_empty());
}

#[test]
fn distinct_without_computed_tail_declines_index_lookup() {
    let params = |distinct: bool, projection: Vec<Projection>| ScanParams {
        collection: "docs".into(),
        alias: None,
        filters: vec![Filter {
            expr: FilterExpr::Comparison {
                field: "tag".into(),
                op: CompareOp::Eq,
                value: SqlValue::String("vip".into()),
            },
        }],
        projection,
        sort_keys: Vec::new(),
        limit: Some(2),
        offset: 0,
        distinct,
        window_functions: Vec::new(),
        indexes: vec![ready_index("tag")],
        temporal: crate::temporal::TemporalScope::default(),
        bitemporal: false,
        has_auto_tier: false,
    };

    // Plain SELECT without DISTINCT uses index lookup.
    assert!(matches!(
        try_document_index_lookup(
            &params(false, vec![Projection::Column("cat".into())]),
            EngineType::DocumentStrict,
        ),
        Some(SqlPlan::DocumentIndexLookup(_))
    ));

    // Multi-key IN populates `values` on DocumentIndexLookupPlan.
    let mut multi_params = params(false, vec![Projection::Column("cat".into())]);
    multi_params.filters = vec![Filter {
        expr: FilterExpr::InList {
            field: "tag".into(),
            values: vec![
                SqlValue::String("a".into()),
                SqlValue::Null,
                SqlValue::String("b".into()),
                SqlValue::String("a".into()),
            ],
        },
    }];
    match try_document_index_lookup(&multi_params, EngineType::DocumentStrict) {
        Some(SqlPlan::DocumentIndexLookup(plan)) => {
            assert_eq!(plan.field, "$.tag");
            assert_eq!(
                plan.values,
                vec![SqlValue::String("a".into()), SqlValue::String("b".into())]
            );
        }
        other => panic!("expected multi-key DocumentIndexLookup, got {other:?}"),
    }

    // Plain SELECT DISTINCT keeps the index lookup and moves DISTINCT + LIMIT onto the tail.
    assert!(matches!(
        try_document_index_lookup(
            &params(true, vec![Projection::Column("cat".into())]),
            EngineType::DocumentStrict,
        ),
        Some(SqlPlan::Subquery {
            input,
            distinct: true,
            limit: Some(2),
            ..
        }) if matches!(*input, SqlPlan::DocumentIndexLookup(ref plan) if !plan.distinct && plan.limit.is_none() && plan.offset == 0)
    ));

    // Computed projection routes DISTINCT + LIMIT onto the wrapping Subquery tail.
    let computed = Projection::Computed {
        expr: SqlExpr::Column {
            table: None,
            name: "cat".into(),
        },
        alias: "c".into(),
    };
    assert!(matches!(
        try_document_index_lookup(&params(true, vec![computed]), EngineType::DocumentStrict,),
        Some(SqlPlan::Subquery {
            distinct: true,
            limit: Some(2),
            ..
        })
    ));
}
