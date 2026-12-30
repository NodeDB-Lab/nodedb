// SPDX-License-Identifier: BUSL-1.1

//! Encode one typed cell into a pgwire `DataRow` per its column type.
//!
//! Every pgwire row encoder renders through [`encode_cell`], so a column
//! type has one rendering. Each arm reads the typed
//! [`nodedb_types::Value`] directly: a timestamp column renders only from an
//! instant — a typed `DateTime`/`NaiveDateTime` or ISO-8601 text — and an
//! integer under it is an error, never a guessed epoch unit. A binary
//! numeric or bool column likewise takes only its own scalar shape, because
//! the RowDescription already told the client how many bytes to read.

use std::error::Error;
use std::fmt::Write as _;

use bytes::{BufMut, BytesMut};
use pgwire::api::Type;
use pgwire::api::results::{DataRowEncoder, FieldFormat};
use pgwire::error::{PgWireError, PgWireResult};
use pgwire::types::ToSqlText;
use pgwire::types::format::FormatOptions;
use postgres_types::{IsNull, ToSql, accepts, to_sql_checked};
use rust_decimal::prelude::ToPrimitive;

use nodedb_types::columnar::{FloatWidth, IntWidth};
use nodedb_types::error::NodeDbError;
use nodedb_types::value::{float4_text, float8_text};
use nodedb_types::{NdbDateTime, Value};

use crate::control::server::pgwire::numeric_narrow::{checked_narrow, checked_narrow_f32};
use crate::control::server::pgwire::types::error_map::shape_error_to_pg;
use crate::control::server::pgwire::types::wire_type::effective_format;
use crate::control::server::response_shape::cell::{
    bytea_hex, cell_text, instant_of, shape_mismatch, value_to_wire_json,
};
use crate::control::server::response_shape::types::DdlColType;

use super::array_text::{PgArrayLiteral, float_array_text};

/// Microseconds from the Unix epoch to the PostgreSQL epoch
/// (2000-01-01 00:00:00 UTC), which binary `timestamp`/`timestamptz` count
/// from.
const PG_EPOCH_OFFSET_MICROS: i64 = 946_684_800_000_000;

/// Encode one cell of column `column` into `encoder` per its column type
/// `ct` and wire `format`.
///
/// `Value::Null` is SQL NULL for every type and format. Under the text
/// format, `Float8`/`Float4` numbers go through pgwire's native float
/// encoder (ryu + `extra_float_digits`) so their bytes match PostgreSQL. A
/// non-finite float renders `NaN`, `Infinity` or `-Infinity`, the
/// PostgreSQL text, where pgwire's encoder would emit `inf`. Binary floats
/// carry the IEEE bits, non-finite ones included.
/// `Timestamp`/`Timestamptz` cells render the instant [`instant_of`] reads
/// as ISO-8601. A `bytea` cell renders `\x` hex of its bytes, a `json` or
/// `jsonb` cell its JSON text, and a float array cell its `{...}` literal.
/// Every other type renders [`cell_text`]. Under the binary format each
/// scalar type takes only its own shape; a mismatch is an error, because
/// the client reads the advertised type's bytes and a text value under it
/// would be misread.
///
/// `format` is the requested format. A type with no binary form renders
/// text under either, as [`effective_format`] decides, and the encoder's
/// schema field carries the same format by [`result_field`].
///
/// [`result_field`]: crate::control::server::pgwire::types::wire_type::result_field
pub(in crate::control::server::pgwire) fn encode_cell(
    encoder: &mut DataRowEncoder,
    column: &str,
    ct: DdlColType,
    format: FieldFormat,
    v: &Value,
) -> PgWireResult<()> {
    if matches!(v, Value::Null) {
        return encoder.encode_field(&None::<&str>);
    }
    let format = effective_format(ct, format);

    // A timestamp column renders the one instant its cell denotes; the
    // encoder picks text (ISO-8601) or binary (PostgreSQL-epoch micros) from
    // the schema's format.
    if matches!(ct, DdlColType::Timestamp | DdlColType::Timestamptz) {
        let instant = instant_of(v, column).map_err(to_pg_error)?;
        return encoder.encode_field(&PgTimestamp(instant));
    }

    // Binary result format: the column's `FieldInfo` is Binary, so
    // `encode_field` emits the value's binary wire form. `effective_format`
    // leaves Binary only for the binary-capable types; the others take the
    // text arms below.
    if format == FieldFormat::Binary {
        match ct {
            DdlColType::Int8 => return encoder.encode_field(&integer_of(column, v)?),
            // Narrowing casts are fallible, so they are `try_from`, not `as`.
            // A stored value wider than the column's declared width cannot be
            // transmitted under a narrowed OID: the client reads exactly 2 or 4
            // bytes and would silently decode a wrapped number. Writes are
            // range-checked (`nodedb_sql::planner::dml`), so this is
            // unreachable for data written through SQL — but rows predating the
            // declared width, or arriving via a non-SQL ingest path, can still
            // be out of range, and those must surface as an error rather than
            // corrupt a value in flight.
            DdlColType::Int4 => {
                // `as i32` is lossless here: `checked_narrow` has already
                // proved the value is inside `IntWidth::I32`.
                let n = checked_narrow(integer_of(column, v)?, IntWidth::I32)?;
                return encoder.encode_field(&(n as i32));
            }
            DdlColType::Int2 => {
                let n = checked_narrow(integer_of(column, v)?, IntWidth::I16)?;
                return encoder.encode_field(&(n as i16));
            }
            DdlColType::Float8 => return encoder.encode_field(&float_of(column, v)?),
            // Unlike the integer arms above this is not a range *constraint*
            // check: narrowing an f64 rounds rather than wraps, so `1.1`
            // arriving as `1.10000002` is correct PostgreSQL `real` behaviour
            // and never an error. Only overflow-to-infinity is refused.
            DdlColType::Float4 => {
                let f = checked_narrow_f32(float_of(column, v)?)?;
                return encoder.encode_field(&f);
            }
            DdlColType::Bool => match v {
                Value::Bool(b) => return encoder.encode_field(b),
                other => return Err(to_pg_error(shape_mismatch(column, "a bool", other))),
            },
            // TEXT/VARCHAR binary wire bytes are identical to text bytes, so
            // the cell renders its text form and is emitted as binary.
            DdlColType::Text | DdlColType::Varchar => return encoder.encode_field(&cell_text(v)),
            DdlColType::Bytea
            | DdlColType::Json
            | DdlColType::Jsonb
            | DdlColType::Float4Array
            | DdlColType::Float8Array
            | DdlColType::Numeric
            | DdlColType::Uuid
            | DdlColType::Timestamp
            | DdlColType::Timestamptz => {}
        }
    }

    match ct {
        // PostgreSQL's `float8out` text: `7`, not `7.0`.
        DdlColType::Float8 => match v {
            Value::Float(f) => encoder.encode_field(&float8_text(*f)),
            Value::Integer(_) | Value::Decimal(_) => {
                encoder.encode_field(&float8_text(float_of(column, v)?))
            }
            other => encoder.encode_field(&cell_text(other)),
        },
        // Same overflow guard as the binary arm: the text rendering of a
        // `real` column must not silently read `Infinity` for a finite stored
        // value either.
        // PostgreSQL's `float4out` text: shortest `f32` digits.
        DdlColType::Float4 => match v {
            Value::Float(f) => encoder.encode_field(&float4_text(checked_narrow_f32(*f)?)),
            Value::Integer(_) | Value::Decimal(_) => {
                encoder.encode_field(&float4_text(checked_narrow_f32(float_of(column, v)?)?))
            }
            other => encoder.encode_field(&cell_text(other)),
        },
        DdlColType::Bytea => encoder.encode_field(&bytea_text(v)),
        DdlColType::Json | DdlColType::Jsonb => encoder.encode_field(&json_text(v)),
        DdlColType::Float4Array => encoder.encode_field(&PgArrayLiteral(float_array_text(
            column,
            v,
            FloatWidth::F32,
        )?)),
        DdlColType::Float8Array => encoder.encode_field(&PgArrayLiteral(float_array_text(
            column,
            v,
            FloatWidth::F64,
        )?)),
        // `numeric` text is the decimal digits and `uuid` text is the
        // hyphenated hex, which is the cell's own text.
        DdlColType::Text
        | DdlColType::Varchar
        | DdlColType::Int8
        | DdlColType::Int4
        | DdlColType::Int2
        | DdlColType::Bool
        | DdlColType::Numeric
        | DdlColType::Uuid
        | DdlColType::Timestamp
        | DdlColType::Timestamptz => encoder.encode_field(&cell_text(v)),
    }
}

/// The text of a `bytea` cell: `\x` hex of its bytes. A cell that is not
/// bytes stands for the UTF-8 bytes of its text form.
fn bytea_text(v: &Value) -> Option<String> {
    match v {
        Value::Bytes(bytes) => Some(bytea_hex(bytes)),
        other => cell_text(other).map(|text| bytea_hex(text.as_bytes())),
    }
}

/// The text of a `json` or `jsonb` cell: the cell's wire JSON. A string
/// cell is a JSON string, quoted.
fn json_text(v: &Value) -> Option<String> {
    match value_to_wire_json(v) {
        serde_json::Value::Null => None,
        json => Some(json.to_string()),
    }
}

/// The integer a binary integer column transmits, or the shape error.
fn integer_of(column: &str, v: &Value) -> PgWireResult<i64> {
    match v {
        Value::Integer(i) => Ok(*i),
        other => Err(to_pg_error(shape_mismatch(column, "an integer", other))),
    }
}

/// The float a binary float column transmits, or the shape error. An
/// integer or a decimal cell widens to the nearest `f64` under both formats:
/// `coalesce(numeric, double precision)` is a float column whose rows keep
/// the type of the branch they took.
fn float_of(column: &str, v: &Value) -> PgWireResult<f64> {
    match v {
        Value::Float(f) => Ok(*f),
        Value::Integer(i) => Ok(*i as f64),
        Value::Decimal(d) => d
            .to_f64()
            .ok_or_else(|| to_pg_error(shape_mismatch(column, "a float", v))),
        other => Err(to_pg_error(shape_mismatch(column, "a float", other))),
    }
}

/// Map a cell error to the pgwire error the client reads, with the SQLSTATE
/// its numeric code maps to.
fn to_pg_error(e: NodeDbError) -> PgWireError {
    shape_error_to_pg(&e)
}

/// An instant as pgwire encodes it under a `timestamp`/`timestamptz`
/// column: ISO-8601 text under the text format, an `i64` of microseconds
/// since the PostgreSQL epoch under the binary format.
#[derive(Debug)]
struct PgTimestamp(NdbDateTime);

impl ToSql for PgTimestamp {
    fn to_sql(
        &self,
        _ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        let micros = self
            .0
            .micros
            .checked_sub(PG_EPOCH_OFFSET_MICROS)
            .ok_or_else(|| {
                Box::<dyn Error + Sync + Send>::from(format!(
                    "timestamp {} is out of range for the PostgreSQL binary encoding",
                    self.0.to_iso8601()
                ))
            })?;
        out.put_i64(micros);
        Ok(IsNull::No)
    }

    accepts!(TIMESTAMP, TIMESTAMPTZ);

    to_sql_checked!();
}

impl ToSqlText for PgTimestamp {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        _format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        let c = self.0.components();
        write!(
            out,
            "{:04}-{:02}-{:02} {:02}:{:02}:{:02}",
            c.year, c.month, c.day, c.hour, c.minute, c.second
        )?;
        if c.microsecond != 0 {
            let mut frac = c.microsecond;
            let mut width = 6usize;
            while frac.is_multiple_of(10) {
                frac /= 10;
                width -= 1;
            }
            write!(out, ".{frac:0width$}")?;
        }
        if *ty == Type::TIMESTAMPTZ {
            out.extend_from_slice(b"+00");
        }
        Ok(IsNull::No)
    }
}

#[cfg(test)]
#[path = "cell_tests.rs"]
mod tests;
