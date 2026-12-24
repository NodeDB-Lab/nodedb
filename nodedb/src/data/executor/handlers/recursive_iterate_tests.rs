use nodedb_query::expr::{BinaryOp, SqlExpr};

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
        base_preds: &base,
        recursive_preds: &[],
        join_link: Some(&link),
        max_iterations: 5,
        distinct: true,
        step: &StepWork::default(),
        limit: usize::MAX,
        budget_bytes: 0,
        deadline: &DeadlineCheck::none(),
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
        base_preds: &base,
        recursive_preds: &[],
        join_link: Some(&link),
        max_iterations: 20_000,
        distinct: true,
        step: &StepWork::default(),
        limit: usize::MAX,
        budget_bytes: 0,
        deadline: &DeadlineCheck::none(),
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
        base_preds: &base,
        recursive_preds: &[],
        join_link: Some(&link),
        max_iterations: 10,
        distinct: true,
        step: &StepWork::default(),
        limit: usize::MAX,
        budget_bytes: 0,
        deadline: &DeadlineCheck::none(),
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
        base_preds: &base,
        recursive_preds: &[],
        join_link: Some(&link),
        max_iterations: 10,
        distinct: true,
        step: &StepWork::default(),
        limit: 5,
        budget_bytes: 0,
        deadline: &DeadlineCheck::none(),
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
        base_preds: &base,
        recursive_preds: &[],
        join_link: None,
        max_iterations: 10,
        distinct: false,
        step: &StepWork::default(),
        limit: usize::MAX,
        budget_bytes: 0,
        deadline: &DeadlineCheck::none(),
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
        base_preds: &base,
        recursive_preds: &[],
        join_link: Some(&link),
        max_iterations: 10,
        distinct: false,
        step: &StepWork::default(),
        limit: usize::MAX,
        budget_bytes: 0,
        deadline: &DeadlineCheck::none(),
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
        base_preds: &base,
        recursive_preds: &[],
        join_link: Some(&link),
        max_iterations: 10,
        distinct: true,
        step: &StepWork::default(),
        limit: usize::MAX,
        budget_bytes: 0,
        deadline: &DeadlineCheck::none(),
    };
    assert_eq!(
        iterate(&rows, &spec, &nodedb_crs::CrsContext::builtin_only())
            .expect("iterate")
            .len(),
        2
    );
}

fn column(alias: &str, field: &str) -> ComputedColumn {
    ComputedColumn {
        alias: alias.into(),
        expr: SqlExpr::Column(field.into()),
    }
}

/// `SELECT id, 0 AS depth` then `SELECT e.id, r.depth + 1`.
fn depth_step(filters: Vec<ScanFilter>) -> StepWork {
    StepWork {
        collection_alias: "e".into(),
        working_alias: "r".into(),
        filters,
        base_columns: vec![
            column("id", "id"),
            ComputedColumn {
                alias: "depth".into(),
                expr: SqlExpr::Literal(Value::Integer(0)),
            },
        ],
        step_columns: vec![
            column("id", "e.id"),
            ComputedColumn {
                alias: "depth".into(),
                expr: SqlExpr::BinaryOp {
                    left: Box::new(SqlExpr::Column("r.depth".into())),
                    op: BinaryOp::Add,
                    right: Box::new(SqlExpr::Literal(Value::Integer(1))),
                },
            },
        ],
    }
}

fn walk(
    rows: &[RecursiveRow],
    step: &StepWork,
    distinct: bool,
    budget_bytes: usize,
) -> Result<Vec<Vec<u8>>, RecursionError> {
    let base = [eq_filter("id", Value::Integer(0))];
    let link = ("parent".to_string(), "id".to_string());
    let spec = RecursionSpec {
        base_preds: &base,
        recursive_preds: &[],
        join_link: Some(&link),
        step,
        max_iterations: 100,
        distinct,
        limit: usize::MAX,
        budget_bytes,
        deadline: &DeadlineCheck::none(),
    };
    iterate(rows, &spec, &nodedb_crs::CrsContext::builtin_only())
}

fn depths(rows: &[Vec<u8>]) -> Vec<Option<Value>> {
    rows.iter()
        .map(|row| field_value(row, "depth").expect("depth"))
        .collect()
}

/// Each step evaluates its SELECT list over the row before it. Wrong value:
/// every `depth` is NULL, the stored row's.
/// Mutation: return `collection_row` from `StepWork::row`.
#[test]
fn a_step_evaluates_its_select_list() {
    let result = walk(&chain(4), &depth_step(Vec::new()), false, 0).expect("walk");
    assert_eq!(
        depths(&result),
        (0..4)
            .map(|depth| Some(Value::Integer(depth)))
            .collect::<Vec<_>>()
    );
}

/// A predicate over the CTE column stops the walk. Wrong value: four rows.
/// Mutation: skip the `all_match_binary` test in `StepWork::row`.
#[test]
fn a_joined_row_predicate_stops_the_walk() {
    let mut below_one = eq_filter("r.depth", Value::Integer(1));
    below_one.op = crate::bridge::scan_filter::FilterOp::Lt;
    let result = walk(&chain(4), &depth_step(vec![below_one]), false, 0).expect("walk");
    assert_eq!(result.len(), 2);
}

/// A row two parents reach is two rows under UNION ALL and one under UNION.
/// Wrong value: one row under UNION ALL.
/// Mutation: dedup `pairs` by collection row in `linked_pairs`.
#[test]
fn union_all_keeps_one_row_per_joined_pair() {
    let rows = vec![
        row("a", &[("id", Value::Integer(0))]),
        row(
            "b",
            &[("id", Value::Integer(0)), ("tag", Value::Integer(1))],
        ),
        row(
            "c",
            &[("id", Value::Integer(1)), ("parent", Value::Integer(0))],
        ),
    ];
    let children = |distinct: bool| {
        walk(&rows, &StepWork::default(), distinct, 0)
            .expect("walk")
            .iter()
            .filter(|body| field_value(body, "id").expect("id") == Some(Value::Integer(1)))
            .count()
    };
    assert_eq!((children(false), children(true)), (2, 1));
}

/// Result rows past the byte budget fail. Wrong value: a prefix, or no bound.
/// Mutation: drop the `charge` call in the step loop.
#[test]
fn result_rows_past_the_budget_fail() {
    let rows = chain(50);
    let one_row = rows[0].body.len();
    assert!(matches!(
        walk(&rows, &StepWork::default(), false, one_row * 10),
        Err(RecursionError::OverBudget(ErrorCode::ResourcesExhausted))
    ));
}
