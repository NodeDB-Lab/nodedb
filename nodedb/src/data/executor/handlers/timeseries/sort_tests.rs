use super::*;
use crate::util::rmpv_value::value_to_rmpv;
use nodedb_query::expr::{BinaryOp, SqlExpr};

fn sort_rows(
    rows: &mut [rmpv::Value],
    sort_keys: &[SortKeySpec],
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<()> {
    sort_rows_with(rows, sort_keys, &[], crs)
}

fn row(pairs: &[(&str, rmpv::Value)]) -> rmpv::Value {
    rmpv::Value::Map(
        pairs
            .iter()
            .map(|(k, v)| (rmpv::Value::String((*k).into()), v.clone()))
            .collect(),
    )
}

fn ints(field: &str, rows: &[rmpv::Value]) -> Vec<i64> {
    rows.iter()
        .map(|r| match field_of(r, field) {
            Some(rmpv::Value::Integer(n)) => n.as_i64().unwrap_or(0),
            _ => i64::MIN,
        })
        .collect()
}

/// A row carries a decimal as its text. A DECIMAL key orders by value,
/// an unflagged text key by its characters.
#[test]
fn a_decimal_key_orders_by_value() {
    let text = |s: &str| rmpv::Value::String(s.into());
    let rows = vec![
        row(&[("p", text("10.5"))]),
        row(&[("p", text("9.1"))]),
        row(&[("p", text("12345678901234567.89"))]),
    ];
    let crs = nodedb_crs::CrsContext::builtin_only();
    let order = |rows: &[rmpv::Value]| -> Vec<String> {
        rows.iter()
            .map(|r| match field_of(r, "p") {
                Some(rmpv::Value::String(s)) => s.as_str().unwrap_or("").to_string(),
                _ => String::new(),
            })
            .collect()
    };
    let mut by_value = rows.clone();
    sort_rows_with(
        &mut by_value,
        &[SortKeySpec::column("p", true)],
        &[true],
        &crs,
    )
    .expect("sort");
    assert_eq!(order(&by_value), ["9.1", "10.5", "12345678901234567.89"]);
    let mut by_text = rows;
    sort_rows(&mut by_text, &[SortKeySpec::column("p", true)], &crs).expect("sort");
    assert_eq!(order(&by_text), ["10.5", "12345678901234567.89", "9.1"]);
}

#[test]
fn descending_order_reverses() {
    let mut rows = vec![
        row(&[("ts", rmpv::Value::Integer(100.into()))]),
        row(&[("ts", rmpv::Value::Integer(300.into()))]),
        row(&[("ts", rmpv::Value::Integer(200.into()))]),
    ];
    sort_rows(
        &mut rows,
        &[SortKeySpec::column("ts", false)],
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("sort");
    assert_eq!(ints("ts", &rows), vec![300, 200, 100]);
}

#[test]
fn ascending_order_sorts_up() {
    let mut rows = vec![
        row(&[("ts", rmpv::Value::Integer(300.into()))]),
        row(&[("ts", rmpv::Value::Integer(100.into()))]),
    ];
    sort_rows(
        &mut rows,
        &[SortKeySpec::column("ts", true)],
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("sort");
    assert_eq!(ints("ts", &rows), vec![100, 300]);
}

#[test]
fn secondary_key_breaks_ties() {
    let mut rows = vec![
        row(&[
            ("host", rmpv::Value::String("a".into())),
            ("ts", rmpv::Value::Integer(200.into())),
        ]),
        row(&[
            ("host", rmpv::Value::String("a".into())),
            ("ts", rmpv::Value::Integer(100.into())),
        ]),
    ];
    sort_rows(
        &mut rows,
        &[
            SortKeySpec::column("host", true),
            SortKeySpec::column("ts", true),
        ],
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("sort");
    assert_eq!(ints("ts", &rows), vec![100, 200]);
}

#[test]
fn nulls_and_missing_fields_sort_last_ascending() {
    let mut rows = vec![
        row(&[("ts", rmpv::Value::Nil)]),
        row(&[("other", rmpv::Value::Integer(1.into()))]),
        row(&[("ts", rmpv::Value::Integer(5.into()))]),
    ];
    sort_rows(
        &mut rows,
        &[SortKeySpec::column("ts", true)],
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("sort");
    assert_eq!(ints("ts", &rows)[0], 5);
}

#[test]
fn integers_and_floats_compare_numerically() {
    let mut rows = vec![
        row(&[("v", rmpv::Value::F64(2.5))]),
        row(&[("v", rmpv::Value::Integer(2.into()))]),
        row(&[("v", rmpv::Value::F64(1.5))]),
    ];
    sort_rows(
        &mut rows,
        &[SortKeySpec::column("v", true)],
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("sort");
    let vs: Vec<nodedb_types::Value> = rows
        .iter()
        .map(|r| cell_value(field_of(r, "v").unwrap()))
        .collect();
    assert_eq!(
        vs,
        vec![
            nodedb_types::Value::Float(1.5),
            nodedb_types::Value::Integer(2),
            nodedb_types::Value::Float(2.5)
        ]
    );
}

#[test]
fn integers_past_two_pow_53_and_u64_sort_exactly() {
    let mut rows = vec![
        row(&[("v", rmpv::Value::Integer(9_007_199_254_740_993_i64.into()))]),
        row(&[("v", rmpv::Value::Integer(u64::MAX.into()))]),
        row(&[("v", rmpv::Value::Integer(9_007_199_254_740_992_i64.into()))]),
        row(&[("v", rmpv::Value::F64(9_007_199_254_740_992.0))]),
    ];
    sort_rows(
        &mut rows,
        &[SortKeySpec::column("v", false)],
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("sort");
    let vs: Vec<rmpv::Value> = rows
        .iter()
        .map(|r| field_of(r, "v").unwrap().clone())
        .collect();
    assert_eq!(
        vs,
        vec![
            rmpv::Value::Integer(u64::MAX.into()),
            rmpv::Value::Integer(9_007_199_254_740_993_i64.into()),
            rmpv::Value::Integer(9_007_199_254_740_992_i64.into()),
            rmpv::Value::F64(9_007_199_254_740_992.0),
        ]
    );
}

#[test]
fn an_unknown_column_leaves_the_order_untouched() {
    let mut rows = vec![
        row(&[("ts", rmpv::Value::Integer(2.into()))]),
        row(&[("ts", rmpv::Value::Integer(1.into()))]),
    ];
    sort_rows(
        &mut rows,
        &[SortKeySpec::column("nope", true)],
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("sort");
    assert_eq!(ints("ts", &rows), vec![2, 1]);
}

#[test]
fn no_sort_keys_is_a_no_op() {
    let mut rows = vec![
        row(&[("ts", rmpv::Value::Integer(2.into()))]),
        row(&[("ts", rmpv::Value::Integer(1.into()))]),
    ];
    sort_rows(&mut rows, &[], &nodedb_crs::CrsContext::builtin_only()).expect("sort");
    assert_eq!(ints("ts", &rows), vec![2, 1]);
}

/// A computed duration key orders by its length, not by its text: two hours
/// come before ten.
#[test]
fn a_computed_duration_orders_by_length() {
    let at = |hours: i64| {
        value_to_rmpv(&Value::NaiveDateTime(
            nodedb_types::NdbDateTime::from_micros(hours * 3_600_000_000),
        ))
    };
    let mut rows = vec![
        row(&[("h", rmpv::Value::from(10)), ("ts", at(10))]),
        row(&[("h", rmpv::Value::from(2)), ("ts", at(2))]),
        row(&[("h", rmpv::Value::from(100)), ("ts", at(100))]),
    ];
    let since_epoch = SortKeySpec {
        expr: SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Column("ts".into())),
            op: BinaryOp::Sub,
            right: Box::new(SqlExpr::Literal(Value::NaiveDateTime(
                nodedb_types::NdbDateTime::from_micros(0),
            ))),
        },
        ascending: true,
        nulls_first: false,
    };
    sort_rows(
        &mut rows,
        &[since_epoch],
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("sort");
    assert_eq!(ints("h", &rows), vec![2, 10, 100]);
}
