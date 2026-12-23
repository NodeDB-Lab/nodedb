use super::super::super::types::ColumnarMemtableConfig;
use super::*;

fn default_config() -> ColumnarMemtableConfig {
    ColumnarMemtableConfig {
        max_memory_bytes: 1024 * 1024,
        hard_memory_limit: 2 * 1024 * 1024,
        max_tag_cardinality: 1000,
    }
}

#[test]
fn drain_returns_data_and_resets() {
    let mut mt = ColumnarMemtable::new_metric(default_config());
    for i in 0..50 {
        use super::super::super::types::ColumnValue;
        mt.ingest_row(
            1,
            &[
                ColumnValue::Timestamp(1000 + i),
                ColumnValue::Float64(i as f64),
            ],
        )
        .expect("ingest");
    }
    assert_eq!(mt.row_count(), 50);

    let result = mt.drain();
    assert_eq!(result.row_count, 50);
    assert_eq!(result.min_ts, 1000);
    assert_eq!(result.max_ts, 1049);
    assert_eq!(result.columns.len(), 2);
    assert_eq!(result.columns[0].len(), 50);
    assert_eq!(result.columns[1].len(), 50);

    // Memtable is reset.
    assert_eq!(mt.row_count(), 0);
    assert!(mt.is_empty());
}

#[test]
fn drain_front_keeps_the_later_rows() {
    use super::super::super::types::{ColumnType, ColumnValue, ColumnarSchema, TimeKind};

    let schema = ColumnarSchema {
        columns: vec![
            ("ts".into(), ColumnType::Timestamp(TimeKind::Millis)),
            ("host".into(), ColumnType::Symbol),
            ("value".into(), ColumnType::Float64),
        ],
        timestamp_idx: 0,
        codecs: Vec::new(),
    };
    let key = |host: &str| SeriesKey::new("cpu", vec![("host".into(), host.into())]);
    let known = vec![(1, key("a")), (2, key("b")), (3, key("c"))];
    let mut mt = ColumnarMemtable::new(schema, default_config());
    // Rows 0..4 are hosts a and b, rows 4..10 hosts b and c.
    let hosts = ["a", "a", "b", "a", "b", "c", "c", "b", "c", "c"];
    for (i, host) in hosts.iter().enumerate() {
        let series = match *host {
            "a" => 1,
            "b" => 2,
            _ => 3,
        };
        mt.ingest_row(
            series,
            &[
                ColumnValue::Timestamp(1000 + i as i64),
                ColumnValue::Symbol((*host).into()),
                ColumnValue::Float64(i as f64),
            ],
        )
        .expect("ingest");
    }
    assert_eq!(mt.series_count(), 3);

    mt.drain_front(4, &known);
    assert_eq!(mt.row_count(), 6);
    assert_eq!((mt.min_ts(), mt.max_ts()), (1004, 1009));
    assert_eq!(mt.series_count(), 2, "host a has no row left");
    let mut ids = mt.series_ids();
    ids.sort_unstable();
    assert_eq!(ids, vec![2, 3]);
    let rest = mt.drain();
    assert_eq!(rest.columns[0].len(), 6);
    assert_eq!(rest.columns[0].as_timestamps().values()[0], 1004);
    assert_eq!(rest.series_row_counts.get(&2), Some(&2));
    assert_eq!(rest.series_row_counts.get(&3), Some(&4));

    let mut metric = ColumnarMemtable::new_metric(default_config());
    metric
        .ingest_row(1, &[ColumnValue::Timestamp(5), ColumnValue::Float64(0.0)])
        .expect("ingest");
    metric.drain_front(1, &[]);
    assert!(metric.is_empty());
    assert_eq!(metric.series_count(), 0);
}

#[test]
fn truncate_to_recounts_the_series_of_the_rows_kept() {
    use super::super::super::types::{ColumnType, ColumnValue, ColumnarSchema, TimeKind};

    let schema = ColumnarSchema {
        columns: vec![
            ("ts".into(), ColumnType::Timestamp(TimeKind::Millis)),
            ("host".into(), ColumnType::Symbol),
            ("value".into(), ColumnType::Float64),
        ],
        timestamp_idx: 0,
        codecs: Vec::new(),
    };
    let key = |host: &str| SeriesKey::new("cpu", vec![("host".into(), host.into())]);
    let known = vec![(1, key("a")), (2, key("b"))];
    let mut mt = ColumnarMemtable::new(schema, default_config());
    for (i, (series, host)) in [(1, "a"), (1, "a"), (2, "b")].iter().enumerate() {
        mt.ingest_row(
            *series,
            &[
                ColumnValue::Timestamp(1000 + i as i64),
                ColumnValue::Symbol((*host).into()),
                ColumnValue::Float64(0.0),
            ],
        )
        .expect("ingest");
    }
    assert_eq!(mt.series_count(), 2);

    mt.truncate_to(2, &known);
    assert_eq!(mt.row_count(), 2);
    assert_eq!((mt.min_ts(), mt.max_ts()), (1000, 1001));
    assert_eq!(mt.series_ids(), vec![1], "host b has no row left");

    mt.truncate_to(0, &known);
    assert!(mt.is_empty());
    assert_eq!(mt.series_count(), 0);
}
