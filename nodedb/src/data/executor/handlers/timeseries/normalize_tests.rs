use super::*;

/// `2020-03-05T10:00:00Z` in epoch microseconds.
const EARLY_MICROS: i64 = 1_583_402_400_000_000;

fn instant() -> MsgpackValue {
    MsgpackValue::Instant(EARLY_MICROS)
}

/// A temporal cell keeps its own kind on the line: an integer stays an
/// integer field, a typed instant becomes its millisecond, and text is
/// never read as a number.
#[test]
fn a_temporal_cell_keeps_its_kind() {
    let rows = vec![vec![
        ("_ts_valid_from".to_string(), instant()),
        ("_ts_valid_until".to_string(), MsgpackValue::Str("5".into())),
        ("_ts_system".to_string(), MsgpackValue::Int(7)),
    ]];
    let ilp = msgpack_rows_to_ilp(&rows, "m", None, &[]).expect("ilp");
    assert_eq!(
        ilp,
        "m _ts_valid_from=1583402400000i,_ts_valid_until=\"5\",_ts_system=7i\n"
    );
    let rows: sonic_rs::Array =
        sonic_rs::from_str(r#"[{"_ts_valid_from":1000,"_ts_valid_until":2.5}]"#).expect("json");
    assert_eq!(
        json_rows_to_ilp(&rows, "m", None, &[]).expect("ilp"),
        "m _ts_valid_from=1000i,_ts_valid_until=2.5\n"
    );
}

/// A typed instant under the declared time key is the line's timestamp —
/// the same nanosecond count its text spelling gives.
#[test]
fn a_typed_instant_time_key_is_the_line_timestamp() {
    let rows = vec![vec![
        ("captured_at".to_string(), instant()),
        ("v".to_string(), MsgpackValue::Float(1.5)),
    ]];
    let ilp = msgpack_rows_to_ilp(&rows, "m", Some("captured_at"), &[]).expect("ilp");
    assert_eq!(ilp, "m v=1.5 1583402400000000000\n");
    let text = vec![vec![
        (
            "captured_at".to_string(),
            MsgpackValue::Str("2020-03-05 10:00:00".into()),
        ),
        ("v".to_string(), MsgpackValue::Float(1.5)),
    ]];
    assert_eq!(
        msgpack_rows_to_ilp(&text, "m", Some("captured_at"), &[]).expect("ilp"),
        "m v=1.5 1583402400000000000\n"
    );
}

/// A SQL row, an ILP line with a tag, and an ILP line with a string
/// field store the same cells. The column type decides the series key:
/// under a `Symbol` column all three key on `host`, under a `Text`
/// column none does. Either way they share one series.
#[test]
fn a_sql_row_and_its_ilp_lines_share_a_series() {
    use crate::engine::timeseries::columnar_memtable::{ColumnType, ColumnarSchema, TimeKind};
    use crate::engine::timeseries::ilp::parse_batch;
    use crate::engine::timeseries::ilp_ingest::{ensure_system_column, line_row, row_series_key};
    use nodedb_types::DatabaseId;
    use nodedb_types::timeseries::SeriesKey;

    let rows = vec![vec![
        ("ts".to_string(), MsgpackValue::Int(1000)),
        ("host".to_string(), MsgpackValue::Str("a".into())),
        ("v".to_string(), MsgpackValue::Float(1.5)),
    ]];
    let sql = msgpack_rows_to_ilp(&rows, "m", Some("ts"), &[]).expect("ilp");
    let batch = format!("{sql}m,host=a v=2.5 2000000000\nm host=\"a\",v=3.5 3000000000\n");
    let lines = parse_batch(&batch).expect("valid ILP").into_lines();
    let cases = [
        (
            ColumnType::Symbol,
            SeriesKey::new("m", vec![("host".into(), "a".into())]),
        ),
        (ColumnType::Text, SeriesKey::new("m", Vec::new())),
    ];
    for (host_type, expected) in cases {
        let mut schema = ColumnarSchema {
            columns: vec![
                ("ts".into(), ColumnType::Timestamp(TimeKind::Millis)),
                ("host".into(), host_type),
                ("v".into(), ColumnType::Float64),
            ],
            timestamp_idx: 0,
            codecs: Vec::new(),
        };
        ensure_system_column(&mut schema);
        let keys: Vec<_> = lines
            .iter()
            .map(|line| {
                let (_, values) = line_row(&schema, line, 0, None).expect("row");
                row_series_key(
                    DatabaseId::DEFAULT,
                    line.measurement.as_ref(),
                    &schema,
                    &values,
                )
                .expect("bare measurement")
            })
            .collect();
        assert_eq!(keys.len(), 3);
        assert!(
            keys.iter().all(|key| *key == expected),
            "{host_type:?}: {keys:?}"
        );
    }
}

/// A typed instant in a non-time column is a string field carrying its
/// ISO 8601 text.
#[test]
fn a_typed_instant_field_is_iso8601_text() {
    let rows = vec![vec![
        ("ts".to_string(), MsgpackValue::Int(7)),
        ("seen".to_string(), instant()),
    ]];
    assert_eq!(
        msgpack_rows_to_ilp(&rows, "m", Some("ts"), &[]).expect("ilp"),
        "m seen=\"2020-03-05T10:00:00.000000Z\" 7000000\n"
    );
}

/// A time-column value the nanosecond timestamp cannot carry is an
/// error naming the column: the row is neither wrapped nor stamped with
/// the clock.
#[test]
fn a_time_key_the_line_cannot_carry_is_an_error() {
    for bad in [
        MsgpackValue::Int(i64::MAX),
        MsgpackValue::Str("not a date".into()),
        MsgpackValue::Bool(true),
    ] {
        let rows = vec![vec![
            ("ts".to_string(), bad),
            ("v".to_string(), MsgpackValue::Int(1)),
        ]];
        let err = msgpack_rows_to_ilp(&rows, "m", Some("ts"), &[]).expect_err("refused");
        assert_eq!(err.kind, ilp::IlpErrorKind::InvalidTimestamp);
        assert!(err.raw.starts_with("ts="), "{err:?}");
    }
}

/// A float time column keeps its fractional millisecond to the
/// nanosecond; NaN, an infinity, and a value past the nanosecond range
/// are refused instead of being stored as the epoch or a wrapped time.
#[test]
fn a_float_time_key_converts_exactly_or_is_refused() {
    let rows = vec![vec![
        ("ts".to_string(), MsgpackValue::Float(1.5)),
        ("v".to_string(), MsgpackValue::Int(1)),
    ]];
    assert_eq!(
        msgpack_rows_to_ilp(&rows, "m", Some("ts"), &[]).expect("ilp"),
        "m v=1i 1500000\n"
    );
    for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 1e300] {
        let rows = vec![vec![
            ("ts".to_string(), MsgpackValue::Float(bad)),
            ("v".to_string(), MsgpackValue::Int(1)),
        ]];
        let err = msgpack_rows_to_ilp(&rows, "m", Some("ts"), &[]).expect_err("refused");
        assert_eq!(err.kind, ilp::IlpErrorKind::InvalidTimestamp);
    }
}

/// The JSON path applies the msgpack time-column rules: a fractional
/// millisecond is kept, and an overflowing or unparseable value is an
/// error rather than a clock stamp or a wrapped time.
#[test]
fn a_json_time_key_follows_the_msgpack_rules() {
    let rows: sonic_rs::Array = sonic_rs::from_str(r#"[{"ts": 2.25, "v": "x"}]"#).expect("json");
    assert_eq!(
        json_rows_to_ilp(&rows, "m", Some("ts"), &[]).expect("ilp"),
        "m v=\"x\" 2250000\n"
    );
    for bad in [
        r#"[{"ts": 9223372036854775807, "v": "x"}]"#,
        r#"[{"ts": 1e300, "v": "x"}]"#,
        r#"[{"ts": "not a date", "v": "x"}]"#,
        r#"[{"ts": true, "v": "x"}]"#,
    ] {
        let rows: sonic_rs::Array = sonic_rs::from_str(bad).expect("json");
        let err = json_rows_to_ilp(&rows, "m", Some("ts"), &[]).expect_err(bad);
        assert_eq!(err.kind, ilp::IlpErrorKind::InvalidTimestamp);
        assert!(err.raw.starts_with("ts="), "{err:?}");
    }
}

/// A NULL time column carries no timestamp, so the ingest clock stamps
/// the row.
#[test]
fn a_null_time_key_carries_no_timestamp() {
    let rows = vec![vec![
        ("ts".to_string(), MsgpackValue::Null),
        ("v".to_string(), MsgpackValue::Int(1)),
    ]];
    assert_eq!(
        msgpack_rows_to_ilp(&rows, "m", Some("ts"), &[]).expect("ilp"),
        "m v=1i\n"
    );
}

/// Text bound for a declared TEXT or SYMBOL column is a string field that
/// parses back to exactly that text. Text bound for a column that is not
/// listed is a number when it spells one.
#[test]
fn declared_text_is_never_read_as_a_number() {
    use crate::engine::timeseries::ilp::{FieldValue, parse_batch};

    let exact = [
        ("tag".to_string(), ColumnType::Text),
        ("host".to_string(), ColumnType::Symbol),
    ];
    for sent in [
        "007",
        "1.50",
        "1e5",
        "-3",
        "a\\b",
        "a\\\\b",
        "say \"hi\"",
        "tail\\",
    ] {
        let rows = vec![vec![
            ("ts".to_string(), MsgpackValue::Int(1)),
            ("tag".to_string(), MsgpackValue::Str(sent.into())),
            ("host".to_string(), MsgpackValue::Str(sent.into())),
            ("v".to_string(), MsgpackValue::Str("2.5".into())),
        ]];
        let line = msgpack_rows_to_ilp(&rows, "m", Some("ts"), &exact).expect("ilp");
        let batch = parse_batch(&line).expect("valid ILP");
        let fields = &batch.lines()[0].fields;
        assert_eq!(fields[0].1, FieldValue::Str(sent.into()), "{line}");
        assert_eq!(fields[1].1, FieldValue::Str(sent.into()), "{line}");
        assert_eq!(fields[2].1, FieldValue::Float(2.5), "{line}");
    }
    let rows: sonic_rs::Array = sonic_rs::from_str(r#"[{"tag":"a\\\\b"}]"#).expect("json");
    let line = json_rows_to_ilp(&rows, "m", Some("ts"), &exact).expect("ilp");
    let batch = parse_batch(&line).expect("valid ILP");
    assert_eq!(
        batch.lines()[0].fields[0].1,
        FieldValue::Str("a\\\\b".into()),
        "{line}"
    );
}

/// A row with no value cell names its declared time key as its one field, so
/// the batch keeps every row. With no declared time key, no field names it.
#[test]
fn a_row_with_no_value_cell_keeps_its_line() {
    let rows = vec![
        vec![
            ("ts".to_string(), MsgpackValue::Int(5)),
            ("v".to_string(), MsgpackValue::Null),
        ],
        vec![
            ("ts".to_string(), MsgpackValue::Null),
            ("v".to_string(), MsgpackValue::Null),
        ],
    ];
    let (text, lines) = msgpack_rows_to_ilp_with_lines(&rows, "m", Some("ts"), &[]).expect("ilp");
    assert_eq!(text, "m ts=5i 5000000\nm ts=0i\n");
    assert_eq!(lines, vec![Some(0), Some(1)]);

    let (text, lines) = msgpack_rows_to_ilp_with_lines(&rows, "m", None, &[]).expect("ilp");
    assert_eq!(text, "");
    assert_eq!(lines, vec![None, None]);

    let rows: sonic_rs::Array = sonic_rs::from_str(r#"[{"ts":5,"v":null}]"#).expect("json");
    assert_eq!(
        json_rows_to_ilp(&rows, "m", Some("ts"), &[]).expect("ilp"),
        "m ts=5i 5000000\n"
    );
}
