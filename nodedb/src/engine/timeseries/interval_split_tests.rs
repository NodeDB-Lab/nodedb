use std::collections::HashMap;

use super::*;
use crate::engine::timeseries::columnar_memtable::{ColumnType, ColumnarSchema, TimeKind};

const HOUR: u64 = 3_600_000;

fn schema() -> ColumnarSchema {
    ColumnarSchema {
        columns: vec![
            ("ts".into(), ColumnType::Timestamp(TimeKind::Millis)),
            ("value".into(), ColumnType::Float64),
        ],
        timestamp_idx: 0,
        codecs: Vec::new(),
    }
}

#[test]
fn rows_split_at_each_interval_boundary() {
    let schema = schema();
    let columns = vec![
        ColumnData::Timestamp(vec![10, 3_600_005, 20, 7_200_000].into()),
        ColumnData::Float64(vec![1.0, 2.0, 3.0, 4.0].into()),
    ];
    let dicts = HashMap::new();
    let view = ColumnarFlushView {
        columns: &columns,
        schema: &schema,
        symbol_dicts: &dicts,
        row_count: 4,
        min_ts: 10,
        max_ts: 7_200_000,
        max_system_ts: 0,
    };
    let buckets = split_by_interval(&view, &PartitionInterval::Duration(HOUR));
    assert_eq!(buckets.len(), 3);
    assert_eq!(buckets[0].rows, vec![0, 2]);
    assert_eq!((buckets[0].start, buckets[0].end), (0, 3_600_000));
    assert_eq!(buckets[1].rows, vec![1]);
    assert_eq!(buckets[2].rows, vec![3]);
    assert_eq!(buckets[0].interval_ms(), HOUR);

    let first = gather_bucket(&view, &buckets[0]).expect("gather");
    assert_eq!(first.row_count, 2);
    assert_eq!((first.min_ts, first.max_ts), (10, 20));
    match &first.columns[1] {
        ColumnData::Float64(values) => assert_eq!(values.values(), [1.0, 3.0]),
        other => panic!("expected Float64, got {other:?}"),
    }
}

/// A continuous aggregate fed one flush split into hourly partitions
/// equals the aggregate computed over every row at once.
#[test]
fn an_aggregate_over_a_split_flush_equals_the_ad_hoc_result() {
    use crate::engine::timeseries::continuous_agg::test_support::{
        T0, ad_hoc, exact_def, exact_rows, int_drain, loaded_manager, materialized,
    };

    let rows = exact_rows();
    let drain = int_drain(&rows);
    let view = drain.view();
    let buckets = split_by_interval(&view, &PartitionInterval::Duration(HOUR));
    assert!(buckets.len() >= 2, "the rows span two hours: {buckets:?}");

    let mut mgr = loaded_manager(vec![
        exact_def("v_1m", "metrics", "1m"),
        exact_def("v_1h", "v_1m", "1h"),
    ]);
    for (index, bucket) in buckets.iter().enumerate() {
        let part = gather_bucket(&view, bucket).expect("gather");
        mgr.on_flush(0, 1, "metrics", &format!("p{index}"), &part, T0);
    }
    assert_eq!(materialized(&mgr, "v_1m"), ad_hoc(&rows, 60_000));
    assert_eq!(materialized(&mgr, "v_1h"), ad_hoc(&rows, 3_600_000));
}

#[test]
fn an_unbounded_interval_keeps_every_row_together() {
    let schema = schema();
    let columns = vec![
        ColumnData::Timestamp(vec![10, 99_999_999].into()),
        ColumnData::Float64(vec![1.0, 2.0].into()),
    ];
    let dicts = HashMap::new();
    let view = ColumnarFlushView {
        columns: &columns,
        schema: &schema,
        symbol_dicts: &dicts,
        row_count: 2,
        min_ts: 10,
        max_ts: 99_999_999,
        max_system_ts: 0,
    };
    let buckets = split_by_interval(&view, &PartitionInterval::Unbounded);
    assert_eq!(buckets.len(), 1);
    assert_eq!(buckets[0].rows, vec![0, 1]);
    assert_eq!(buckets[0].interval_ms(), 0);
}
