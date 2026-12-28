use super::*;

#[test]
fn materialize_empty_single_crdt_and_composite_keys() {
    let mut filters = Vec::new();
    let mut target_keys = vec![SqlValue::String("stale".into())];
    materialize_selection_targets(
        &mut filters,
        &mut target_keys,
        &["id".to_string()],
        Vec::new(),
        true,
    )
    .expect("empty materialize");
    assert!(target_keys.is_empty());
    assert!(matches!(
        filters.as_slice(),
        [Filter { expr: FilterExpr::InList { field, values } }] if field == "id" && values.is_empty()
    ));

    filters.clear();
    materialize_selection_targets(
        &mut filters,
        &mut target_keys,
        &["id".to_string()],
        vec![vec![SqlValue::String("a".into())]],
        false,
    )
    .expect("non-crdt materialize");
    assert!(target_keys.is_empty());
    assert!(matches!(
        filters.as_slice(),
        [Filter { expr: FilterExpr::InList { field, values } }]
            if field == "id" && values == &[SqlValue::String("a".into())]
    ));

    filters.clear();
    materialize_selection_targets(
        &mut filters,
        &mut target_keys,
        &["id".to_string()],
        vec![vec![SqlValue::String("a".into())]],
        true,
    )
    .expect("crdt materialize");
    assert_eq!(target_keys, vec![SqlValue::String("a".into())]);

    filters.clear();
    materialize_selection_targets(
        &mut filters,
        &mut target_keys,
        &["a".to_string(), "b".to_string()],
        vec![
            vec![SqlValue::Int(1), SqlValue::String("x".into())],
            vec![SqlValue::Int(2), SqlValue::String("y".into())],
        ],
        false,
    )
    .expect("composite materialize");
    assert!(target_keys.is_empty());
    assert!(matches!(
        filters.as_slice(),
        [Filter { expr: FilterExpr::Or(clauses) }] if clauses.len() == 2
    ));
}

/// The write judges a selected row again, so a condition beside the selection
/// stays. No selected key means no row, whatever the condition says.
#[test]
fn selected_keys_join_the_condition_of_the_write() {
    let condition = Filter {
        expr: FilterExpr::Comparison {
            field: "n".into(),
            op: CompareOp::Ge,
            value: SqlValue::Int(1),
        },
    };
    let targets = |matched| {
        let mut filters = vec![condition.clone()];
        materialize_selection_targets(
            &mut filters,
            &mut Vec::new(),
            &["id".to_string()],
            matched,
            false,
        )
        .expect("materialize");
        filters
    };
    assert!(matches!(
        targets(vec![vec![SqlValue::Int(7)]]).as_slice(),
        [
            Filter { expr: FilterExpr::InList { values, .. } },
            Filter { expr: FilterExpr::Comparison { .. } },
        ] if values == &[SqlValue::Int(7)]
    ));
    assert!(matches!(
        targets(Vec::new()).as_slice(),
        [Filter { expr: FilterExpr::InList { values, .. } }] if values.is_empty()
    ));
}

#[test]
fn canonical_tuple_bytes_normalizes_negative_zero_and_converts_values() {
    let a = canonical_tuple_bytes(&[SqlValue::Float(-0.0)]).expect("bytes");
    let b = canonical_tuple_bytes(&[SqlValue::Float(0.0)]).expect("bytes");
    assert_eq!(a, b);
    assert_eq!(
        nodedb_value_to_sql_value(&Value::Integer(42)).expect("int"),
        SqlValue::Int(42)
    );
    assert_eq!(
        nodedb_value_to_sql_value(&Value::Uuid("00000000-0000-0000-0000-000000000001".into()))
            .expect("uuid"),
        SqlValue::Uuid("00000000-0000-0000-0000-000000000001".into())
    );
}
