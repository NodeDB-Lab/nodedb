use super::*;
use crate::data::executor::response_codec::encode_binary_rows;
use nodedb_physical::physical_plan::{DocumentOp, SetOpKind};
use nodedb_types::{DatabaseId, QualifiedCollection, Value};

fn scan() -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::Scan {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        filters: Vec::new(),
        rls_filters: Vec::new(),
        limit: 10,
        offset: 0,
        sort_keys: Vec::new(),
        distinct: false,
        projection: Vec::new(),
        computed_columns: Vec::new(),
        window_functions: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        prefilter: None,
    })
}

/// A gathered derived table: its rows are flat relational rows.
fn subquery() -> PhysicalPlan {
    PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
        child: Box::new(PhysicalPlan::Query(QueryOp::SetOp {
            inputs: vec![scan(), scan()],
            op: SetOpKind::UnionAll,
            columns: vec![
                vec!["k".to_string(), "data".to_string()],
                vec!["k".to_string(), "data".to_string()],
            ],
            computed: vec![Vec::new(), Vec::new()],
        })),
        mode: ExchangeMode::Gather {
            as_aggregate: false,
        },
    }))
}

fn row(k: i64, data: Value) -> Vec<u8> {
    nodedb_types::value_to_msgpack(&Value::Object(
        [
            ("k".to_string(), Value::Integer(k)),
            ("data".to_string(), data),
        ]
        .into(),
    ))
    .unwrap()
}

/// A JOIN input from a subquery whose rows are `{k, data}` keeps both
/// columns: the row shape comes from the plan, so a column named `data`
/// is never read as a scan envelope's body.
#[test]
fn subquery_rows_named_k_and_data_keep_both_columns() {
    let rows = vec![
        row(
            1,
            Value::Object([("x".to_string(), Value::Integer(1))].into()),
        ),
        row(2, Value::String("y".into())),
    ];
    let outcome = GatherOutcome::without_reads(vec![encode_binary_rows(&rows)]);
    let context = describe_row_context(&subquery());
    assert_eq!(context, RowContext::Flat);
    assert_eq!(
        relational_rows(false, &outcome, false, context).unwrap(),
        encode_binary_rows(&rows)
    );
}

/// The same rows under a scan's row shape are not envelopes: they carry
/// no `id`, so the split is an error, never a guess.
#[test]
fn flat_rows_under_a_scan_shape_are_an_error() {
    let rows = vec![row(1, Value::Integer(1))];
    let outcome = GatherOutcome::without_reads(vec![encode_binary_rows(&rows)]);
    assert!(matches!(
        relational_rows(false, &outcome, false, describe_row_context(&scan())),
        Err(crate::Error::Codec { .. })
    ));
}
