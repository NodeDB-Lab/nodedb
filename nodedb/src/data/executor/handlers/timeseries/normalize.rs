// SPDX-License-Identifier: BUSL-1.1

//! Rewriting every timeseries ingest payload shape into line protocol — where
//! a structured ingest's values become the values that are STORED (time
//! column moves to the line's timestamp, numeric strings become numbers).
//! Anything reasoning about the persisted row (RLS gate, resolve pass) must
//! go through here, not the submitted values.

use nodedb_types::columnar::schema::{TS_SYSTEM, TS_VALID_FROM, TS_VALID_UNTIL};
use nodedb_types::datetime::NdbDateTime;
use sonic_rs::{JsonContainerTrait, JsonValueTrait};

use super::msgpack_decode::MsgpackValue;
use crate::data::executor::strict_format::float_to_i64;
use crate::engine::timeseries::columnar_memtable::ColumnType;
use crate::engine::timeseries::ilp::{self, IlpError};

/// The declared DECIMAL, UUID and BOOLEAN columns of the collection being
/// ingested, as `(column, type)`. Their values travel so the column reads
/// them exactly: a DECIMAL float or text and a UUID text are string fields,
/// never a number parsed from the text.
pub(in crate::data::executor) type ExactColumns = [(String, ColumnType)];

/// The declared type of `column` among `exact`, when it is one of them.
fn exact_type(exact: &ExactColumns, column: &str) -> Option<ColumnType> {
    exact
        .iter()
        .find(|(name, _)| name == column)
        .map(|(_, ty)| *ty)
}

/// `text` as a quoted ILP string field value.
fn ilp_string(text: &str) -> String {
    format!("\"{}\"", text.replace('\"', "\\\""))
}

/// Nanoseconds per millisecond — line protocol timestamps are nanoseconds, the
/// stored time column is milliseconds.
pub(super) const NANOS_PER_MILLI: i64 = 1_000_000;

/// Nanoseconds per microsecond — a typed instant carries epoch microseconds.
const NANOS_PER_MICRO: i64 = 1_000;

/// Microseconds per millisecond. A temporal column stores milliseconds.
const MICROS_PER_MILLI: i64 = 1_000;

/// The ISO 8601 text of a typed instant, for a non-time column that stores
/// it: the ILP line carries it as a string field, the same way a client
/// that spells the instant as text sends it.
fn instant_to_iso8601(micros: i64) -> String {
    NdbDateTime::from_micros(micros).to_iso8601()
}

/// Is `column` the time column of the row being ingested? Matches only the
/// declared `TIME_KEY` when DDL exists; falls back to conventional names
/// (`ts`/`timestamp`/`time`) only for a measurement with no DDL behind it.
pub(in crate::data::executor) fn is_time_column(column: &str, declared: Option<&str>) -> bool {
    match declared {
        Some(time_key) => column.eq_ignore_ascii_case(time_key),
        None => {
            let lower = column.to_lowercase();
            lower == "ts" || lower == "timestamp" || lower == "time"
        }
    }
}

/// Parse a datetime string to nanoseconds since Unix epoch. Accepts
/// RFC3339/ISO8601 with timezone, and common formats without (treated as UTC).
pub(super) fn parse_ts_string_to_nanos(s: &str) -> Option<i64> {
    use chrono::{DateTime, NaiveDateTime, TimeZone, Utc};

    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return dt.timestamp_nanos_opt();
    }

    let formats = [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S",
    ];
    for fmt in &formats {
        if let Ok(ndt) = NaiveDateTime::parse_from_str(s, fmt) {
            return Utc.from_utc_datetime(&ndt).timestamp_nanos_opt();
        }
    }

    None
}

/// Whether `column` is `_ts_system`, `_ts_valid_from` or `_ts_valid_until`.
fn is_temporal_column(column: &str) -> bool {
    [TS_SYSTEM, TS_VALID_FROM, TS_VALID_UNTIL].contains(&column)
}

/// The ILP field a temporal cell travels as. Each value keeps its own kind,
/// so the temporal gate judges the value the client sent. An integer is
/// milliseconds, and a typed instant converts to its millisecond. A NULL
/// cell names no value, as in every other column.
fn msgpack_temporal_field(key: &str, val: &MsgpackValue) -> Option<String> {
    match val {
        MsgpackValue::Int(ms) => Some(format!("{key}={ms}i")),
        MsgpackValue::UInt(ms) => Some(format!("{key}={ms}u")),
        MsgpackValue::Instant(micros) => {
            Some(format!("{key}={}i", micros.div_euclid(MICROS_PER_MILLI)))
        }
        MsgpackValue::Float(f) => Some(format!("{key}={f}")),
        MsgpackValue::Str(s) => Some(format!("{key}={}", ilp_string(s))),
        MsgpackValue::Bool(b) => Some(format!("{key}={b}")),
        MsgpackValue::Null => None,
    }
}

/// [`msgpack_temporal_field`] for a JSON cell. A JSON integer stays an
/// integer field, never a float. An array or an object travels as its JSON
/// text, so the gate refuses it.
fn json_temporal_field(key: &str, val: &sonic_rs::Value) -> Option<String> {
    if val.is_null() {
        None
    } else if let Some(ms) = val.as_i64() {
        Some(format!("{key}={ms}i"))
    } else if let Some(ms) = val.as_u64() {
        Some(format!("{key}={ms}u"))
    } else if let Some(f) = val.as_f64() {
        Some(format!("{key}={f}"))
    } else if let Some(b) = val.as_bool() {
        Some(format!("{key}={b}"))
    } else if let Some(s) = val.as_str() {
        Some(format!("{key}={}", ilp_string(s)))
    } else {
        Some(format!("{key}={}", ilp_string(&val.to_string())))
    }
}

/// One line's accumulated fields and timestamp, rendered into `buf`.
/// Returns `true` when a line was written, `false` when `fields` was empty.
fn push_line(
    buf: &mut String,
    measurement: &str,
    fields: &[String],
    timestamp_ns: Option<i64>,
) -> bool {
    if fields.is_empty() {
        return false;
    }
    buf.push_str(measurement);
    buf.push(' ');
    buf.push_str(&fields.join(","));
    if let Some(ts) = timestamp_ns {
        buf.push(' ');
        buf.push_str(&ts.to_string());
    }
    buf.push('\n');
    true
}

/// Normalize decoded MessagePack rows into line protocol.
///
/// A row whose time column is absent or NULL carries no timestamp, and the
/// ingest clock stamps it. A time column that holds a value the line cannot
/// carry — text that is not a datetime, a boolean, or an instant past the
/// nanosecond range — is an error: stamping such a row with the clock would
/// store a point at a time the client never wrote.
pub(in crate::data::executor) fn msgpack_rows_to_ilp(
    rows: &[Vec<(String, MsgpackValue)>],
    measurement: &str,
    time_key: Option<&str>,
    exact: &ExactColumns,
) -> Result<String, IlpError> {
    msgpack_rows_to_ilp_with_lines(rows, measurement, time_key, exact).map(|(ilp, _)| ilp)
}

/// Normalize decoded MessagePack rows into line protocol and report, for each
/// input row, the emitted 0-based ILP line index (`None` when `push_line`
/// skipped the row because it had no non-null fields).
pub(in crate::data::executor) fn msgpack_rows_to_ilp_with_lines(
    rows: &[Vec<(String, MsgpackValue)>],
    measurement: &str,
    time_key: Option<&str>,
    exact: &ExactColumns,
) -> Result<(String, Vec<Option<usize>>), IlpError> {
    let mut ilp_buf = String::new();
    let mut line_indices = Vec::with_capacity(rows.len());
    let mut next_line = 0usize;
    for (line_number, row) in rows.iter().enumerate() {
        let mut fields = Vec::new();
        let mut timestamp_ns: Option<i64> = None;

        for (key, val) in row {
            if is_time_column(key, time_key) {
                timestamp_ns = time_column_nanos(val, key, line_number + 1)?;
                continue;
            }

            if is_temporal_column(key) {
                fields.extend(msgpack_temporal_field(key, val));
                continue;
            }
            let declared = exact_type(exact, key);
            match val {
                // A DECIMAL float travels as its shortest decimal text, so
                // the column reads the number the client sent.
                MsgpackValue::Float(f) if matches!(declared, Some(ColumnType::Decimal(_))) => {
                    fields.push(format!("{key}={}", ilp_string(&f.to_string())));
                }
                // Text bound for a DECIMAL or UUID column keeps every digit.
                MsgpackValue::Str(s) if declared.is_some() => {
                    fields.push(format!("{key}={}", ilp_string(s)));
                }
                MsgpackValue::Float(f) => fields.push(format!("{key}={f}")),
                MsgpackValue::Int(n) => fields.push(format!("{key}={n}i")),
                // An unsigned field keeps its exact number. A column whose
                // type cannot hold it refuses the line at ingest.
                MsgpackValue::UInt(u) => fields.push(format!("{key}={u}u")),
                MsgpackValue::Str(s) => {
                    // Recover the numeric type `SqlValue::Decimal` encoded as a
                    // string, so schema inference picks Float64/Int64, not Symbol.
                    if let Ok(i) = s.parse::<i64>() {
                        fields.push(format!("{key}={i}i"));
                    } else if let Ok(f) = s.parse::<f64>()
                        && f.is_finite()
                    {
                        fields.push(format!("{key}={f}"));
                    } else {
                        fields.push(format!("{key}=\"{}\"", s.replace('\"', "\\\"")));
                    }
                }
                // An instant in a non-time column is carried as ISO 8601 text,
                // the form a text-spelled instant field takes above.
                MsgpackValue::Instant(micros) => {
                    fields.push(format!("{key}=\"{}\"", instant_to_iso8601(*micros)));
                }
                MsgpackValue::Bool(b) => fields.push(format!("{key}={b}")),
                MsgpackValue::Null => {}
            }
        }

        if push_line(&mut ilp_buf, measurement, &fields, timestamp_ns) {
            line_indices.push(Some(next_line));
            next_line += 1;
        } else {
            line_indices.push(None);
        }
    }
    Ok((ilp_buf, line_indices))
}

/// The nanosecond timestamp a time-column cell denotes: `None` when the cell
/// is NULL (the clock stamps the row), an error when the cell holds a value
/// no timestamp can carry.
fn time_column_nanos(
    val: &MsgpackValue,
    column: &str,
    line_number: usize,
) -> Result<Option<i64>, IlpError> {
    let invalid = |detail: &str| {
        IlpError::new(
            line_number,
            &format!("{column}={detail}"),
            0..0,
            ilp::IlpErrorKind::InvalidTimestamp,
        )
    };
    match val {
        MsgpackValue::Null => Ok(None),
        MsgpackValue::Str(s) => parse_ts_string_to_nanos(s)
            .map(Some)
            .ok_or_else(|| invalid(&format!("\"{s}\""))),
        MsgpackValue::Int(n) => n
            .checked_mul(NANOS_PER_MILLI)
            .map(Some)
            .ok_or_else(|| invalid(&n.to_string())),
        // Past `i64::MAX` milliseconds: no timestamp holds it.
        MsgpackValue::UInt(u) => Err(invalid(&u.to_string())),
        MsgpackValue::Float(f) => float_millis_to_nanos(*f)
            .map(Some)
            .ok_or_else(|| invalid(&f.to_string())),
        // A typed instant of either kind: the stored time column is the
        // instant's millisecond count whatever the kind.
        MsgpackValue::Instant(micros) => micros
            .checked_mul(NANOS_PER_MICRO)
            .map(Some)
            .ok_or_else(|| invalid(&instant_to_iso8601(*micros))),
        MsgpackValue::Bool(b) => Err(invalid(&b.to_string())),
    }
}

/// A float count of epoch milliseconds as epoch nanoseconds. A fractional
/// millisecond is kept to the nanosecond, the line timestamp unit. A part
/// below one nanosecond rounds half to even, as PostgreSQL's
/// `to_timestamp(double precision)` rounds below its own unit. `None` for
/// NaN, an infinity, or a value past the nanosecond range.
fn float_millis_to_nanos(ms: f64) -> Option<i64> {
    float_to_i64((ms * NANOS_PER_MILLI as f64).round_ties_even())
}

/// The nanosecond timestamp a JSON time-column cell denotes, under the same
/// rules as [`time_column_nanos`]: `None` for JSON null, an error for a value
/// no timestamp can carry.
fn json_time_column_nanos(
    val: &sonic_rs::Value,
    column: &str,
    line_number: usize,
) -> Result<Option<i64>, IlpError> {
    let invalid = |detail: &str| {
        IlpError::new(
            line_number,
            &format!("{column}={detail}"),
            0..0,
            ilp::IlpErrorKind::InvalidTimestamp,
        )
    };
    if val.is_null() {
        return Ok(None);
    }
    if let Some(s) = val.as_str() {
        return parse_ts_string_to_nanos(s)
            .map(Some)
            .ok_or_else(|| invalid(&format!("\"{s}\"")));
    }
    if let Some(n) = val.as_i64() {
        return n
            .checked_mul(NANOS_PER_MILLI)
            .map(Some)
            .ok_or_else(|| invalid(&n.to_string()));
    }
    if let Some(f) = val.as_f64() {
        return float_millis_to_nanos(f)
            .map(Some)
            .ok_or_else(|| invalid(&f.to_string()));
    }
    let detail = match val.as_bool() {
        Some(b) => b.to_string(),
        None if val.is_array() => "<array>".to_string(),
        None => "<object>".to_string(),
    };
    Err(invalid(&detail))
}

/// Normalize decoded JSON rows into line protocol. The JSON value model
/// carries no decimal-as-string case, so no string is re-parsed as a number.
/// A time column that holds a value the line cannot carry is an error, as it
/// is for [`msgpack_rows_to_ilp`].
pub(in crate::data::executor) fn json_rows_to_ilp(
    rows: &sonic_rs::Array,
    measurement: &str,
    time_key: Option<&str>,
    exact: &ExactColumns,
) -> Result<String, IlpError> {
    let mut ilp_buf = String::new();
    for (line_number, row_val) in rows.iter().enumerate() {
        let Some(obj) = row_val.as_object() else {
            continue;
        };

        let mut fields = Vec::new();
        let mut timestamp_ns: Option<i64> = None;

        for (key, val) in obj.iter() {
            if is_time_column(key, time_key) {
                timestamp_ns = json_time_column_nanos(val, key, line_number + 1)?;
                continue;
            }

            if is_temporal_column(key) {
                fields.extend(json_temporal_field(key, val));
                continue;
            }
            // A DECIMAL number travels as text: an integer exactly, a float
            // as its shortest decimal text.
            let decimal_text = if matches!(exact_type(exact, key), Some(ColumnType::Decimal(_))) {
                val.as_i64()
                    .map(|n| n.to_string())
                    .or_else(|| val.as_u64().map(|u| u.to_string()))
                    .or_else(|| val.as_f64().map(|f| f.to_string()))
            } else {
                None
            };
            if let Some(text) = decimal_text {
                fields.push(format!("{key}={}", ilp_string(&text)));
            } else if let Some(f) = val.as_f64() {
                fields.push(format!("{key}={f}"));
            } else if let Some(n) = val.as_i64() {
                fields.push(format!("{key}={n}i"));
            } else if let Some(s) = val.as_str() {
                fields.push(format!("{key}=\"{}\"", s.replace('\"', "\\\"")));
            } else if let Some(b) = val.as_bool() {
                fields.push(format!("{key}={b}"));
            }
        }

        push_line(&mut ilp_buf, measurement, &fields, timestamp_ns);
    }
    Ok(ilp_buf)
}

#[cfg(test)]
mod tests {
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
        use crate::engine::timeseries::ilp_ingest::{
            ensure_system_column, line_row, row_series_key,
        };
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
        let rows: sonic_rs::Array =
            sonic_rs::from_str(r#"[{"ts": 2.25, "v": "x"}]"#).expect("json");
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
}
