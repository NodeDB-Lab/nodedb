use super::*;

/// Two rows of one millisecond carry distinct ordinals, and the newest
/// system time is the larger ordinal itself, not its millisecond.
#[test]
fn the_newest_system_time_is_the_exact_ordinal() {
    let schema = ColumnarSchema {
        columns: vec![
            ("timestamp".into(), ColumnType::Timestamp(TimeKind::Millis)),
            (TS_SYSTEM.into(), ColumnType::Int64),
        ],
        timestamp_idx: 0,
        codecs: Vec::new(),
    };
    let first = nodedb_types::ms_to_ordinal_upper(5_000) - 10;
    let second = first + 3;
    let columns = vec![
        ColumnData::Timestamp(vec![1, 2].into()),
        ColumnData::Int64(vec![second, first].into()),
    ];
    assert_eq!(max_system_ts_of(&schema, &columns), second);
    assert_eq!(max_system_ts_of(&ColumnarSchema::metric_default(), &[]), 0);
}
