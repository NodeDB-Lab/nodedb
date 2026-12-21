use super::*;

fn row(id: &str, fields: &[(&str, Value)]) -> RecursiveRow {
    let map = fields
        .iter()
        .map(|(k, v)| ((*k).to_string(), v.clone()))
        .collect();
    RecursiveRow {
        id: id.to_string(),
        body: zerompk::to_msgpack_vec(&Value::Object(map)).expect("encode row"),
    }
}

#[test]
fn native_link_and_distinct_preserve_rich_values() {
    let id = Value::Decimal("123456789.123456789".parse().expect("decimal"));
    let child_id = Value::Decimal("123456789.123456790".parse().expect("decimal"));
    let rows = vec![
        row(
            "root",
            &[("id", id.clone()), ("bytes", Value::Bytes(vec![0, 255]))],
        ),
        row("child", &[("id", child_id.clone()), ("parent", id.clone())]),
    ];
    let base = [eq_filter("id", id)];
    let link = ("parent".into(), "id".into());
    let spec = RecursionSpec {
        rls_preds: &[],
        base_preds: &base,
        recursive_preds: &[],
        join_link: Some(&link),
        max_iterations: 5,
        distinct: true,
        limit: usize::MAX,
    };
    let result = iterate(&rows, &spec, &nodedb_crs::CrsContext::builtin_only()).expect("iterate");
    assert_eq!(result.len(), 2);
    assert_eq!(field_value(&result[1], "id").expect("id"), Some(child_id));
    assert_eq!(
        field_value(&result[0], "bytes").expect("bytes"),
        Some(Value::Bytes(vec![0, 255]))
    );
    assert!(field_value(&[0x92, 7, 0x81], "id").is_err());
}

fn eq_filter(field: &str, value: Value) -> ScanFilter {
    ScanFilter {
        field: field.into(),
        op: crate::bridge::scan_filter::FilterOp::Eq,
        value,
        clauses: Vec::new(),
        expr: None,
    }
}

/// A chain past 10,000 rows: every link is followed, never cut at a
/// row count.
fn chain(len: i64) -> Vec<RecursiveRow> {
    (0..len)
        .map(|i| {
            let parent = if i == 0 {
                Value::Null
            } else {
                Value::Integer(i - 1)
            };
            row(
                &format!("r{i}"),
                &[("id", Value::Integer(i)), ("parent", parent)],
            )
        })
        .collect()
}

#[test]
fn a_tree_walk_past_ten_thousand_rows_returns_every_row() {
    let rows = chain(10_500);
    let base = [eq_filter("id", Value::Integer(0))];
    let link = ("parent".to_string(), "id".to_string());
    let spec = RecursionSpec {
        rls_preds: &[],
        base_preds: &base,
        recursive_preds: &[],
        join_link: Some(&link),
        max_iterations: 20_000,
        distinct: true,
        limit: usize::MAX,
    };
    assert_eq!(
        iterate(&rows, &spec, &nodedb_crs::CrsContext::builtin_only())
            .expect("iterate")
            .len(),
        10_500
    );
}

#[test]
fn the_iteration_bound_fails_loudly() {
    let rows = chain(50);
    let base = [eq_filter("id", Value::Integer(0))];
    let link = ("parent".to_string(), "id".to_string());
    let spec = RecursionSpec {
        rls_preds: &[],
        base_preds: &base,
        recursive_preds: &[],
        join_link: Some(&link),
        max_iterations: 10,
        distinct: true,
        limit: usize::MAX,
    };
    assert!(matches!(
        iterate(&rows, &spec, &nodedb_crs::CrsContext::builtin_only()),
        Err(RecursionError::DepthExceeded { max_depth: 10 })
    ));
}

#[test]
fn an_explicit_limit_stops_the_recursion() {
    let rows = chain(50);
    let base = [eq_filter("id", Value::Integer(0))];
    let link = ("parent".to_string(), "id".to_string());
    let spec = RecursionSpec {
        rls_preds: &[],
        base_preds: &base,
        recursive_preds: &[],
        join_link: Some(&link),
        max_iterations: 10,
        distinct: true,
        limit: 5,
    };
    assert_eq!(
        iterate(&rows, &spec, &nodedb_crs::CrsContext::builtin_only())
            .expect("iterate")
            .len(),
        5
    );
}

/// A filter-only recursion without DISTINCT returns each base row once:
/// the step that admits every collection row skips the rows the base
/// already returned.
#[test]
fn a_filter_only_union_all_returns_each_base_row_once() {
    let mut rows = vec![row(
        "root",
        &[
            ("id", Value::String("root".into())),
            ("parent", Value::Null),
        ],
    )];
    for i in 0..3 {
        rows.push(row(
            &format!("c{i}"),
            &[
                ("id", Value::String(format!("c{i}"))),
                ("parent", Value::String("root".into())),
            ],
        ));
    }
    let base = [eq_filter("id", Value::String("root".into()))];
    let spec = RecursionSpec {
        rls_preds: &[],
        base_preds: &base,
        recursive_preds: &[],
        join_link: None,
        max_iterations: 10,
        distinct: false,
        limit: usize::MAX,
    };
    let results = iterate(&rows, &spec, &nodedb_crs::CrsContext::builtin_only()).expect("iterate");
    let roots = results
        .iter()
        .filter(|body| field_value(body, "id").unwrap() == Some(Value::String("root".into())))
        .count();
    assert_eq!((results.len(), roots), (4, 1));
}

/// A linked recursion without DISTINCT returns the root once and each
/// child once.
#[test]
fn a_linked_union_all_returns_the_root_once() {
    let mut rows = vec![row(
        "root",
        &[
            ("id", Value::String("root".into())),
            ("parent", Value::Null),
        ],
    )];
    for i in 0..3 {
        rows.push(row(
            &format!("c{i}"),
            &[
                ("id", Value::String(format!("c{i}"))),
                ("parent", Value::String("root".into())),
            ],
        ));
    }
    let base = [eq_filter("id", Value::String("root".into()))];
    let link = ("parent".to_string(), "id".to_string());
    let spec = RecursionSpec {
        rls_preds: &[],
        base_preds: &base,
        recursive_preds: &[],
        join_link: Some(&link),
        max_iterations: 10,
        distinct: false,
        limit: usize::MAX,
    };
    assert_eq!(
        iterate(&rows, &spec, &nodedb_crs::CrsContext::builtin_only())
            .expect("iterate")
            .len(),
        4
    );
}

/// The link compares by WHERE equality: a text parent `'0'` follows the
/// integer id `0`.
#[test]
fn the_link_matches_by_where_equality() {
    let rows = vec![
        row("a", &[("id", Value::Integer(0))]),
        row(
            "b",
            &[
                ("id", Value::Integer(1)),
                ("parent", Value::String("0".into())),
            ],
        ),
    ];
    let base = [eq_filter("id", Value::Integer(0))];
    let link = ("parent".to_string(), "id".to_string());
    let spec = RecursionSpec {
        rls_preds: &[],
        base_preds: &base,
        recursive_preds: &[],
        join_link: Some(&link),
        max_iterations: 10,
        distinct: true,
        limit: usize::MAX,
    };
    assert_eq!(
        iterate(&rows, &spec, &nodedb_crs::CrsContext::builtin_only())
            .expect("iterate")
            .len(),
        2
    );
}
