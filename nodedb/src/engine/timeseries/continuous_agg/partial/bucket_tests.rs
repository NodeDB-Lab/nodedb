use super::*;
use crate::engine::timeseries::continuous_agg::definition::{
    ContinuousAggregateDef, RefreshPolicy,
};

fn expr(function: AggFunction, column: &str) -> AggregateExpr {
    AggregateExpr {
        function,
        source_column: column.into(),
        output_column: String::new(),
    }
}

fn layout(aggregates: Vec<AggregateExpr>) -> ColumnLayout {
    ColumnLayout::of(&ContinuousAggregateDef {
        database_id: 0,
        name: "a".into(),
        source: "s".into(),
        bucket_interval: "1m".into(),
        bucket_interval_ms: 60_000,
        group_by: Vec::new(),
        aggregates,
        refresh_policy: RefreshPolicy::OnFlush,
        retention_period_ms: 0,
        stale: false,
        incarnation: Default::default(),
    })
}

#[test]
fn finalize_keeps_integer_types() {
    let exprs = vec![
        expr(AggFunction::Count, "*"),
        expr(AggFunction::Sum, "v"),
        expr(AggFunction::Min, "v"),
        expr(AggFunction::Max, "v"),
        expr(AggFunction::Avg, "v"),
    ];
    let layout = layout(exprs.clone());
    let mut p = PartialAggregate::new(0, Vec::new(), &layout);
    for (ts, v) in [i64::MAX, i64::MAX].iter().enumerate() {
        p.count += 1;
        p.columns[0].add_int(ts as i64, *v);
    }
    let out: Vec<Value> = exprs
        .iter()
        .map(|e| p.finalize(e, &layout).unwrap())
        .collect();
    assert_eq!(out[0], Value::Integer(2));
    assert_eq!(
        out[1],
        Value::Decimal(rust_decimal::Decimal::from_i128_with_scale(
            2 * i128::from(i64::MAX),
            0
        ))
    );
    assert_eq!(out[2], Value::Integer(i64::MAX));
    assert_eq!(out[3], Value::Integer(i64::MAX));
    // PostgreSQL: avg(i64::MAX, i64::MAX) over bigint is numeric
    // 9223372036854775807, with no fraction at the total's weight.
    assert_eq!(
        out[4],
        Value::Decimal(rust_decimal::Decimal::from(i64::MAX))
    );
}

#[test]
fn column_without_cells_is_null() {
    let exprs = vec![expr(AggFunction::Sum, "v"), expr(AggFunction::Min, "v")];
    let layout = layout(exprs.clone());
    let mut p = PartialAggregate::new(0, Vec::new(), &layout);
    p.count = 3;
    for e in &exprs {
        assert_eq!(p.finalize(e, &layout).unwrap(), Value::Null);
    }
    // `COUNT(v)` counts present cells. `COUNT(*)` counts rows.
    assert_eq!(
        p.finalize(&expr(AggFunction::Count, "v"), &layout).unwrap(),
        Value::Integer(0)
    );
    assert_eq!(
        p.finalize(&expr(AggFunction::Count, "*"), &layout).unwrap(),
        Value::Integer(3)
    );
}

#[test]
fn merge_mapped_takes_matching_columns() {
    let up_layout = layout(vec![
        expr(AggFunction::Sum, "a"),
        expr(AggFunction::Sum, "b"),
    ]);
    let down_layout = layout(vec![expr(AggFunction::Sum, "b")]);
    let mut up = PartialAggregate::new(0, Vec::new(), &up_layout);
    up.count = 1;
    up.columns[0].add_int(0, 5);
    up.columns[1].add_int(0, 7);
    let mut down = PartialAggregate::new(0, Vec::new(), &down_layout);
    down.merge_mapped(&up, &down_layout.map_from(&up_layout));
    assert_eq!(down.count, 1);
    assert_eq!(
        down.finalize(&expr(AggFunction::Sum, "b"), &down_layout)
            .unwrap(),
        Value::Integer(7)
    );
}

#[test]
fn count_distinct_returns_zero_on_empty_bucket_and_counts_non_numeric_types() {
    let exprs = [
        expr(AggFunction::CountDistinct, "tag"),
        expr(AggFunction::CountDistinct, "missing"),
    ];
    let l = layout(vec![exprs[0].clone()]);
    let mut empty = PartialAggregate::new(0, Vec::new(), &l);
    assert_eq!(empty.finalize(&exprs[0], &l).unwrap(), Value::Integer(0));
    assert_eq!(empty.finalize(&exprs[1], &l).unwrap(), Value::Integer(0));

    empty.count = 3;
    assert_eq!(empty.finalize(&exprs[0], &l).unwrap(), Value::Integer(0));

    empty.columns[0].add_text(1, "host-a");
    empty.columns[0].add_text(2, "host-b");
    empty.columns[0].add_text(3, "host-a");
    assert_eq!(empty.finalize(&exprs[0], &l).unwrap(), Value::Integer(2));
}
