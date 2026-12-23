// SPDX-License-Identifier: BUSL-1.1

//! Rewriting every timeseries ingest payload shape into line protocol — where
//! a structured ingest's values become the values that are STORED (time
//! column moves to the line's timestamp, numeric strings become numbers
//! unless the column's declaration keeps them as text).
//! Anything reasoning about the persisted row (RLS gate, resolve pass) must
//! go through here, not the submitted values.

use nodedb_types::columnar::schema::{TS_SYSTEM, TS_VALID_FROM, TS_VALID_UNTIL};
use nodedb_types::datetime::NdbDateTime;
use sonic_rs::{JsonContainerTrait, JsonValueTrait};

use super::msgpack_decode::MsgpackValue;
use crate::data::executor::strict_format::float_to_i64;
use crate::engine::timeseries::columnar_memtable::ColumnType;
use crate::engine::timeseries::ilp::{self, IlpError};

/// The declared TEXT, SYMBOL, DECIMAL, UUID and BOOLEAN columns of the
/// collection being ingested, as `(column, type)`. Text bound for one of them
/// is a string field holding that text, never a number parsed from it. A
/// DECIMAL float travels as its decimal text.
pub(in crate::data::executor) type ExactColumns = [(String, ColumnType)];

/// The declared type of `column` among `exact`, when it is one of them.
fn exact_type(exact: &ExactColumns, column: &str) -> Option<ColumnType> {
    exact
        .iter()
        .find(|(name, _)| name == column)
        .map(|(_, ty)| *ty)
}

/// `text` as a quoted ILP string field value. The backslash is escaped
/// first, so the parser reads back exactly `text`.
fn ilp_string(text: &str) -> String {
    format!("\"{}\"", text.replace('\\', "\\\\").replace('\"', "\\\""))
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
///
/// Line protocol needs one field at least. A row with no value cell names its
/// declared time key as that field. The ingest takes the time column from the
/// line's timestamp, never from a field, so the row stores its time and NULL
/// cells.
///
/// Returns `false`, with no line written, for a row with no value cell and no
/// declared time key.
fn push_line(
    buf: &mut String,
    measurement: &str,
    fields: &[String],
    time_key: Option<&str>,
    timestamp_ns: Option<i64>,
) -> bool {
    let field_set = match (fields.is_empty(), time_key) {
        (false, _) => fields.join(","),
        (true, Some(column)) => {
            let millis = timestamp_ns.map_or(0, |ns| ns / NANOS_PER_MILLI);
            format!("{column}={millis}i")
        }
        (true, None) => return false,
    };
    buf.push_str(measurement);
    buf.push(' ');
    buf.push_str(&field_set);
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
/// input row, the emitted 0-based ILP line index. `None` marks a row
/// [`push_line`] writes no line for.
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
                // Text bound for a declared column that keeps text is stored
                // as sent.
                MsgpackValue::Str(s) if declared.is_some() => {
                    fields.push(format!("{key}={}", ilp_string(s)));
                }
                MsgpackValue::Float(f) => fields.push(format!("{key}={f}")),
                MsgpackValue::Int(n) => fields.push(format!("{key}={n}i")),
                // An unsigned field keeps its exact number. A column whose
                // type cannot hold it refuses the line at ingest.
                MsgpackValue::UInt(u) => fields.push(format!("{key}={u}u")),
                // A numeric column, or a column with no declaration: text
                // that spells a number is that number. A decimal literal
                // arrives here as its text too.
                MsgpackValue::Str(s) => {
                    if let Ok(i) = s.parse::<i64>() {
                        fields.push(format!("{key}={i}i"));
                    } else if let Ok(f) = s.parse::<f64>()
                        && f.is_finite()
                    {
                        fields.push(format!("{key}={f}"));
                    } else {
                        fields.push(format!("{key}={}", ilp_string(s)));
                    }
                }
                // An instant in a non-time column is carried as ISO 8601 text,
                // the form a text-spelled instant field takes above.
                MsgpackValue::Instant(micros) => {
                    let text = instant_to_iso8601(*micros);
                    fields.push(format!("{key}={}", ilp_string(&text)));
                }
                MsgpackValue::Bool(b) => fields.push(format!("{key}={b}")),
                MsgpackValue::Null => {}
            }
        }

        if push_line(&mut ilp_buf, measurement, &fields, time_key, timestamp_ns) {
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
                fields.push(format!("{key}={}", ilp_string(s)));
            } else if let Some(b) = val.as_bool() {
                fields.push(format!("{key}={b}"));
            }
        }

        push_line(&mut ilp_buf, measurement, &fields, time_key, timestamp_ns);
    }
    Ok(ilp_buf)
}

#[cfg(test)]
#[path = "normalize_tests.rs"]
mod tests;
