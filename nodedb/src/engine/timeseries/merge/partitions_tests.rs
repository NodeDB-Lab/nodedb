use nodedb_types::timeseries::PartitionState;

use super::*;
use crate::engine::timeseries::columnar_memtable::TimeKind;

const MILLIS: ColumnType = ColumnType::Timestamp(TimeKind::Millis);

fn meta(min_ts: i64, max_ts: i64, rows: u64, lsn: u64) -> PartitionMeta {
    PartitionMeta {
        min_ts,
        max_ts,
        row_count: rows,
        size_bytes: 0,
        schema_version: 1,
        state: PartitionState::Sealed,
        interval_ms: 3_600_000,
        last_flushed_wal_lsn: lsn,
        column_stats: HashMap::new(),
        max_system_ts: 0,
        ended_at: None,
    }
}

fn source(columns: Vec<(&str, ColumnType, ColumnData)>, meta: PartitionMeta) -> MergeSource {
    let (schema_cols, data): (Vec<(String, ColumnType)>, Vec<ColumnData>) = columns
        .into_iter()
        .map(|(n, t, d)| ((n.to_string(), t), d))
        .unzip();
    MergeSource {
        schema: ColumnarSchema {
            columns: schema_cols,
            timestamp_idx: 0,
            codecs: Vec::new(),
        },
        columns: data,
        symbol_dicts: HashMap::new(),
        meta,
    }
}

fn merged(outcome: MergeOutcome) -> MergedPartition {
    match outcome {
        MergeOutcome::Merged(m) => m,
        MergeOutcome::Incompatible(reason) => panic!("refused: {reason}"),
    }
}

/// A column only a later source has keeps its values. The earlier
/// source's rows read it as null.
#[test]
fn the_schema_is_the_union_of_the_sources() {
    let a = source(
        vec![
            ("ts", MILLIS, ColumnData::Timestamp(vec![1, 3].into())),
            (
                "v",
                ColumnType::Float64,
                ColumnData::Float64(vec![1.0, 3.0].into()),
            ),
        ],
        meta(1, 3, 2, 10),
    );
    let b = source(
        vec![
            ("ts", MILLIS, ColumnData::Timestamp(vec![2].into())),
            (
                "v",
                ColumnType::Float64,
                ColumnData::Float64(vec![2.0].into()),
            ),
            ("n", ColumnType::Int64, ColumnData::Int64(vec![7].into())),
        ],
        meta(2, 2, 1, 20),
    );
    let m = merged(merge_sources(vec![a, b]).expect("merges"));
    let names: Vec<&str> = m
        .drain
        .schema
        .columns
        .iter()
        .map(|(n, _)| n.as_str())
        .collect();
    assert_eq!(names, vec!["ts", "v", "n"]);
    assert!(matches!(&m.drain.columns[0], ColumnData::Timestamp(v) if v.values() == [1, 2, 3]));
    let ColumnData::Int64(added) = &m.drain.columns[2] else {
        panic!("integer column");
    };
    assert_eq!(
        added.iter().collect::<Vec<_>>(),
        vec![None, Some(7), None],
        "a row stored before the column reads NULL, not 0"
    );
    assert_eq!(m.drain.row_count, 3);
    assert_eq!((m.drain.min_ts, m.drain.max_ts), (1, 3));
    assert_eq!(m.last_flushed_wal_lsn, 20);
    assert_eq!(m.interval_ms, 3_600_000);
}

/// Rows with equal timestamps keep the order of their sources.
#[test]
fn equal_timestamps_keep_source_order() {
    let a = source(
        vec![
            ("ts", MILLIS, ColumnData::Timestamp(vec![5].into())),
            (
                "v",
                ColumnType::Float64,
                ColumnData::Float64(vec![1.0].into()),
            ),
        ],
        meta(5, 5, 1, 1),
    );
    let b = source(
        vec![
            ("ts", MILLIS, ColumnData::Timestamp(vec![5].into())),
            (
                "v",
                ColumnType::Float64,
                ColumnData::Float64(vec![2.0].into()),
            ),
        ],
        meta(5, 5, 1, 2),
    );
    let m = merged(merge_sources(vec![a, b]).expect("merges"));
    assert!(matches!(&m.drain.columns[1], ColumnData::Float64(v) if v.values() == [1.0, 2.0]));
}

/// A merged dictionary larger than one memtable generation's tag cap
/// keeps every value.
#[test]
fn symbols_merge_without_a_cardinality_cap() {
    const PER_SOURCE: u32 = 60_000;
    let make = |offset: u32, lsn: u64| {
        let mut dict = SymbolDictionary::new();
        let mut ids = Vec::new();
        for i in 0..PER_SOURCE {
            ids.push(
                dict.resolve(&format!("host-{}", offset + i), u32::MAX)
                    .expect("resolves"),
            );
        }
        let mut s = source(
            vec![
                (
                    "ts",
                    MILLIS,
                    ColumnData::Timestamp((0..i64::from(PER_SOURCE)).collect::<Vec<_>>().into()),
                ),
                ("host", ColumnType::Symbol, ColumnData::Symbol(ids)),
            ],
            meta(0, i64::from(PER_SOURCE) - 1, u64::from(PER_SOURCE), lsn),
        );
        s.symbol_dicts.insert(1, dict);
        s
    };
    let m = merged(merge_sources(vec![make(0, 1), make(PER_SOURCE, 2)]).expect("merges"));
    let dict = m.drain.symbol_dicts.get(&1).expect("dictionary");
    assert_eq!(dict.len(), 2 * PER_SOURCE as usize);
    let ColumnData::Symbol(ids) = &m.drain.columns[1] else {
        panic!("symbol column");
    };
    assert!(ids.iter().all(|&id| id != NULL_SYMBOL_ID));
}

/// A null symbol stays null, and a symbol keeps its string.
#[test]
fn symbols_keep_their_strings_and_nulls() {
    let make = |host: &str, ts: i64, lsn: u64| {
        let mut dict = SymbolDictionary::new();
        let id = dict.resolve(host, u32::MAX).expect("resolves");
        let mut s = source(
            vec![
                ("ts", MILLIS, ColumnData::Timestamp(vec![ts, ts + 1].into())),
                (
                    "host",
                    ColumnType::Symbol,
                    ColumnData::Symbol(vec![id, NULL_SYMBOL_ID]),
                ),
            ],
            meta(ts, ts + 1, 2, lsn),
        );
        s.symbol_dicts.insert(1, dict);
        s
    };
    let m = merged(merge_sources(vec![make("a", 0, 1), make("b", 10, 2)]).expect("merges"));
    let dict = m.drain.symbol_dicts.get(&1).expect("dictionary");
    let ColumnData::Symbol(ids) = &m.drain.columns[1] else {
        panic!("symbol column");
    };
    let strings: Vec<Option<&str>> = ids
        .iter()
        .map(|&id| (id != NULL_SYMBOL_ID).then(|| dict.get(id)).flatten())
        .collect();
    assert_eq!(strings, vec![Some("a"), None, Some("b"), None]);
}

/// Sources with different intervals, time columns or column types are
/// left unmerged.
#[test]
fn incompatible_sources_are_refused() {
    let base = || {
        source(
            vec![
                ("ts", MILLIS, ColumnData::Timestamp(vec![1].into())),
                (
                    "v",
                    ColumnType::Float64,
                    ColumnData::Float64(vec![1.0].into()),
                ),
            ],
            meta(1, 1, 1, 1),
        )
    };
    let mut other_interval = base();
    other_interval.meta.interval_ms = 1;
    assert!(matches!(
        merge_sources(vec![base(), other_interval]),
        Ok(MergeOutcome::Incompatible(_))
    ));
    let other_type = source(
        vec![
            ("ts", MILLIS, ColumnData::Timestamp(vec![1].into())),
            ("v", ColumnType::Int64, ColumnData::Int64(vec![1].into())),
        ],
        meta(1, 1, 1, 1),
    );
    assert!(matches!(
        merge_sources(vec![base(), other_type]),
        Ok(MergeOutcome::Incompatible(_))
    ));
    let other_time = source(
        vec![("t2", MILLIS, ColumnData::Timestamp(vec![1].into()))],
        meta(1, 1, 1, 1),
    );
    assert!(matches!(
        merge_sources(vec![base(), other_time]),
        Ok(MergeOutcome::Incompatible(_))
    ));
}

/// A column whose length is not its partition's row count is corruption.
#[test]
fn a_short_column_is_corruption() {
    let bad = source(
        vec![("ts", MILLIS, ColumnData::Timestamp(vec![1].into()))],
        meta(1, 1, 2, 1),
    );
    assert!(matches!(
        merge_sources(vec![bad]),
        Err(crate::Error::SegmentCorrupted { .. })
    ));
}
