// SPDX-License-Identifier: BUSL-1.1

//! Value conversions: a decoded columnar row → its projected response
//! object, and timeseries columnar cell → raw msgpack for the timeseries scan
//! path.

use std::borrow::Cow;
use std::collections::HashMap;

use nodedb_types::value::Value;

use crate::data::executor::handlers::columnar_write::user_cell;

/// Project a decoded columnar row into the scan's response object: column
/// projection, the forced `_ts_system` audit column, and computed
/// (scalar-expression) columns. Shared by the flushed-segment scan, the base
/// memtable scan loop, the in-transaction overlay merge
/// (`merge_overlay_into_columnar_scan`), and the predicate DML row read, so a
/// staged row's object is built identically to a base row's.
///
/// Every cell is carried as the `Value` the row reader typed it as, so a
/// declared `TIMESTAMP` / `TIMESTAMPTZ` cell is an instant here and is
/// written as the instant ext by `value_to_msgpack`, from the live memtable
/// and from a flushed segment alike. The bitemporal `_ts_system`,
/// `_ts_valid_from`, `_ts_valid_until` columns are declared `Int64` and stay
/// integers, which `i64::MIN` / `i64::MAX` unbounded sentinels need.
/// `_ts_system` stores a system-time ordinal and reads as its epoch
/// millisecond (`user_cell`). The valid-time columns hold epoch
/// milliseconds.
///
/// A computed column evaluates over the whole stored row. Its expression can
/// read a column the projection leaves out, as `ST_AsText(loc)` does beside a
/// projected `name`. The output then keeps the projected columns and the
/// computed aliases only. A computed alias that is also projected keeps the
/// projected value, as the document projection does. Any other computed
/// alias carries the evaluated value, even when a stored column shares its
/// name.
pub(in crate::data::executor) fn row_to_projected_value(
    row: &[Value],
    schema: &nodedb_types::columnar::ColumnarSchema,
    projection: &[String],
    computed_cols: &[crate::bridge::expr_eval::ComputedColumn],
    all_versions: bool,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<Value> {
    let keep_every_column = projection.is_empty();
    let mut obj: HashMap<String, Value> = HashMap::with_capacity(schema.columns.len());
    for (i, col_def) in schema.columns.iter().enumerate() {
        let force_system_col =
            all_versions && col_def.name == nodedb_types::columnar::schema::TS_SYSTEM;
        if !keep_every_column && !force_system_col && !projection.iter().any(|p| p == &col_def.name)
        {
            continue;
        }
        if let Some(cell) = row.get(i) {
            obj.insert(col_def.name.clone(), user_cell(col_def, cell));
        }
    }
    if !computed_cols.is_empty() {
        let lookup = |field: &str| {
            if field == nodedb_query::expr::WHOLE_ROW_COLUMN {
                return Some(Cow::Owned(row_to_value(row, schema)));
            }
            let idx = schema.columns.iter().rposition(|c| c.name == field)?;
            let cell = row.get(idx)?;
            let column = schema.columns.get(idx)?;
            if field == nodedb_types::columnar::schema::TS_SYSTEM || matches!(cell, Value::Bytes(_))
            {
                Some(Cow::Owned(user_cell(column, cell)))
            } else {
                Some(Cow::Borrowed(cell))
            }
        };
        for cc in computed_cols {
            if projection.iter().any(|p| p == &cc.alias) {
                continue;
            }
            // A computed column is projection-shaped: a division/modulo-by-
            // zero fails the whole scan rather than silently materializing
            // NULL into the response row.
            let v = cc.expr.eval_with(&lookup, crs)?;
            obj.insert(cc.alias.clone(), v);
        }
    }
    Ok(Value::Object(obj))
}

/// A decoded columnar row as the object a user reads, holding every stored
/// column (`row_values_to_user_object`).
pub(in crate::data::executor) fn row_to_value(
    row: &[Value],
    schema: &nodedb_types::columnar::ColumnarSchema,
) -> Value {
    crate::data::executor::handlers::columnar_write::row_values_to_user_object(schema, row)
}

/// Write a timeseries columnar memtable cell value directly as msgpack bytes.
///
/// Encodes the column value at the given row index directly into `buf`
/// without intermediate decoding. Used by timeseries raw_scan and aggregate
/// handlers that still use the internal `ColumnarMemtable`.
///
/// A time cell is written as its column's kind says: an instant column
/// yields a typed instant ext, a `Millis` column the integer stored. `Err`
/// when a stored millisecond count overflows the microsecond range an
/// instant carries; the cell is never written wrapped. `Err` when the cell
/// does not read as its declared type, never a written NULL. Only a NULL cell
/// is written NULL: a stored NaN or infinity is written as that float.
pub(in crate::data::executor) fn emit_column_value(
    buf: &mut Vec<u8>,
    mt: &crate::engine::timeseries::columnar_memtable::ColumnarMemtable,
    col_idx: usize,
    col_type: &crate::engine::timeseries::columnar_memtable::ColumnType,
    col_data: &crate::engine::timeseries::columnar_memtable::ColumnData,
    row_idx: usize,
) -> crate::Result<()> {
    use crate::data::executor::handlers::timeseries::cell_read::{TsCell, read_ts_cell};
    let column = mt
        .schema()
        .columns
        .get(col_idx)
        .map_or("", |(name, _)| name.as_str());
    match read_ts_cell(
        col_data,
        *col_type,
        column,
        mt.symbol_dict(col_idx),
        row_idx,
    )? {
        TsCell::Time(kind, millis) => write_time_cell(buf, kind, millis)?,
        TsCell::Float(v) => nodedb_query::msgpack_scan::write_f64(buf, v),
        TsCell::Null => nodedb_query::msgpack_scan::write_null(buf),
        TsCell::Symbol(s) => nodedb_query::msgpack_scan::write_str(buf, s),
        TsCell::Int(n) => nodedb_query::msgpack_scan::write_i64(buf, n),
        // A plain row carries a decimal as the decimal ext, and a UUID as its
        // text: the forms `nodedb_types::value_to_msgpack` writes them in.
        TsCell::Decimal(d) => {
            buf.extend_from_slice(&[0xD8, nodedb_types::json_msgpack::EXT_DECIMAL as u8]);
            buf.extend_from_slice(&d.serialize());
        }
        TsCell::Uuid(bytes) => {
            nodedb_query::msgpack_scan::write_str(buf, &uuid::Uuid::from_bytes(bytes).to_string())
        }
        TsCell::Bool(b) => nodedb_query::msgpack_scan::write_bool(buf, b),
    }
    Ok(())
}

/// Epoch microseconds for a stored millisecond count.
///
/// `Err` when `millis * 1000` overflows `i64`: the stored value cannot be
/// expressed as an instant, and wrapping it would hand back a different one.
fn instant_micros(millis: i64) -> crate::Result<i64> {
    nodedb_types::NdbDateTime::from_millis(millis)
        .map(|dt| dt.micros)
        .map_err(|e| crate::Error::Internal {
            detail: format!("timeseries time cell at {millis} ms: {e}"),
        })
}

/// Write a stored millisecond time cell as the value its kind denotes.
pub(in crate::data::executor) fn write_time_cell(
    buf: &mut Vec<u8>,
    kind: crate::engine::timeseries::columnar_memtable::TimeKind,
    millis: i64,
) -> crate::Result<()> {
    use crate::engine::timeseries::columnar_memtable::TimeKind;
    match kind {
        TimeKind::Instant(k) => nodedb_types::write_instant(buf, k, instant_micros(millis)?),
        TimeKind::Millis => nodedb_query::msgpack_scan::write_i64(buf, millis),
    }
    Ok(())
}

/// The rmpv cell for a stored millisecond time value, typed by its kind.
///
/// An instant column yields the ten-byte instant ext, a `Millis` column the
/// integer stored.
pub(in crate::data::executor) fn rmpv_time_cell(
    kind: crate::engine::timeseries::columnar_memtable::TimeKind,
    millis: i64,
) -> crate::Result<rmpv::Value> {
    use crate::engine::timeseries::columnar_memtable::TimeKind;
    Ok(match kind {
        TimeKind::Instant(k) => {
            rmpv::Value::Ext(k.ext_type(), instant_micros(millis)?.to_be_bytes().to_vec())
        }
        TimeKind::Millis => rmpv::Value::Integer(millis.into()),
    })
}

#[cfg(test)]
#[path = "convert_tests.rs"]
mod tests;
