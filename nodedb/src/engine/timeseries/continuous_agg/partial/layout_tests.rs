use super::*;
use crate::engine::timeseries::continuous_agg::definition::{AggregateExpr, RefreshPolicy};

fn expr(function: AggFunction, column: &str) -> AggregateExpr {
    AggregateExpr {
        function,
        source_column: column.into(),
        output_column: String::new(),
    }
}

fn def(aggregates: Vec<AggregateExpr>) -> ContinuousAggregateDef {
    ContinuousAggregateDef {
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
    }
}

#[test]
fn one_slot_per_distinct_column() {
    let layout = ColumnLayout::of(&def(vec![
        expr(AggFunction::Count, "*"),
        expr(AggFunction::Sum, "v"),
        expr(AggFunction::Max, "w"),
        expr(AggFunction::CountDistinct, "v"),
    ]));
    assert_eq!(layout.columns(), ["v".to_string(), "w".to_string()]);
    assert_eq!(layout.sketches(0), [AggFunction::CountDistinct]);
    assert!(layout.sketches(1).is_empty());
    assert_eq!(layout.slot("*"), None);
}

#[test]
fn map_from_matches_columns_by_name() {
    let up = ColumnLayout::of(&def(vec![
        expr(AggFunction::Sum, "a"),
        expr(AggFunction::Sum, "b"),
    ]));
    let down = ColumnLayout::of(&def(vec![
        expr(AggFunction::Sum, "b"),
        expr(AggFunction::Sum, "c"),
    ]));
    assert_eq!(down.map_from(&up), vec![Some(1), None]);
}
