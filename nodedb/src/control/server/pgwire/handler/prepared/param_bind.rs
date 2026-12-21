// SPDX-License-Identifier: BUSL-1.1

//! Convert pgwire extended-query portal parameters (text or binary wire
//! format) into typed `nodedb_sql::ParamValue` for AST/DSL binding.

use bytes::Bytes;
use pgwire::api::Type;
use pgwire::error::{PgWireError, PgWireResult};
use postgres_types::FromSql;

use super::param_array::binary_array;
use super::param_array_text::text_array;
use super::param_composite::{
    array_member, binary_interval, binary_json, binary_tagged, is_tagged_type, text_interval,
    text_json, text_tagged,
};
use super::param_typed::{
    binary_timestamp, binary_uuid, pg_error, text_bytea, text_timestamp, text_uuid,
};

/// Convert pgwire portal parameters to typed `ParamValue` for AST-level binding.
///
/// Uses per-parameter format codes from the pgwire 0.38 `Format` API to determine
/// whether each parameter was sent in text or binary format.
///
/// Binary-format `BOOL`/`INT2`/`INT4`/`INT8`/`FLOAT4`/`FLOAT8` are decoded directly
/// via their well-specified `postgres_types::FromSql` binary encodings.
/// Binary-format `TEXT`/`VARCHAR`/`BPCHAR`/`UNKNOWN` fall through to the text path
/// below — the binary wire encoding of these types *is* the text bytes, so
/// reusing `pgwire_text_to_param` is correct, not a workaround.
///
/// Binary-format `NUMERIC` is decoded via `rust_decimal`'s `FromSql` impl
/// (the variable-length base-10000 digit encoding), producing the same
/// `ParamValue::Decimal` as the text path. Overflow, NaN, and +/-Infinity
/// payloads come back as typed errors mapped to SQLSTATE 22P02.
///
/// Binary-format `TIMESTAMP` and `TIMESTAMPTZ` are decoded directly: an
/// 8-byte big-endian microsecond offset from 2000-01-01T00:00:00Z, converted
/// to `NdbDateTime` (which stores microseconds since the Unix epoch).
///
/// Binary-format `UUID` is its 16 bytes, decoded to `ParamValue::Uuid`.
/// Binary-format `BYTEA` is the raw bytes, decoded to `ParamValue::Bytes`.
///
/// Binary-format `JSON` / `JSONB` binds as the typed object, array or
/// scalar its text spells, `INTERVAL` as an exact duration, and an array
/// type as its elements, each by the rule for the element type (see
/// `param_composite` and `param_array`). A parameter of type `any` (OID
/// 2276) is a tagged NodeDB value: its binary form is the tagged
/// MessagePack of an object or array, every leaf typed (see
/// `nodedb_sql::params_value`).
///
/// Every other binary-format type (DATE, TIME, user-defined types, ...) is
/// rejected with SQLSTATE 0A000 rather than silently mis-decoded as UTF-8
/// text — its bytes may happen to be valid UTF-8 without being a valid text
/// representation of the type.
pub(super) fn convert_portal_params(
    params: &[Option<Bytes>],
    param_types: &[Option<Type>],
    param_format: &pgwire::api::portal::Format,
) -> PgWireResult<Vec<nodedb_sql::ParamValue>> {
    let mut result = Vec::with_capacity(params.len());
    for (i, param) in params.iter().enumerate() {
        let pg_type = param_types
            .get(i)
            .and_then(|t| t.as_ref())
            .unwrap_or(&Type::UNKNOWN);

        let pv = match param {
            None => nodedb_sql::ParamValue::Null,
            Some(bytes) => {
                if param_format.is_binary(i) {
                    convert_binary_param(bytes, pg_type, i)?
                } else {
                    let text = decode_utf8_param(bytes, i)?;
                    pgwire_text_to_param(text, pg_type, i)?
                }
            }
        };
        result.push(pv);
    }
    Ok(result)
}

/// Decode a single binary-format parameter.
fn convert_binary_param(
    bytes: &Bytes,
    pg_type: &Type,
    index: usize,
) -> PgWireResult<nodedb_sql::ParamValue> {
    if let Some(member) = array_member(pg_type) {
        return binary_array(bytes, member, index, &convert_binary_param);
    }
    if is_tagged_type(pg_type) {
        return binary_tagged(bytes, index);
    }
    match *pg_type {
        Type::BOOL => {
            decode_binary::<bool>(bytes, pg_type, index).map(nodedb_sql::ParamValue::Bool)
        }
        Type::INT2 => {
            decode_binary::<i16>(bytes, pg_type, index).map(nodedb_sql::ParamValue::Int16)
        }
        Type::INT4 => {
            decode_binary::<i32>(bytes, pg_type, index).map(nodedb_sql::ParamValue::Int32)
        }
        Type::INT8 => {
            decode_binary::<i64>(bytes, pg_type, index).map(nodedb_sql::ParamValue::Int64)
        }
        Type::FLOAT4 => decode_binary::<f32>(bytes, pg_type, index)
            .map(|v| nodedb_sql::ParamValue::Float64(v as f64)),
        Type::FLOAT8 => {
            decode_binary::<f64>(bytes, pg_type, index).map(nodedb_sql::ParamValue::Float64)
        }
        // Binary wire bytes for these types are already the text
        // representation — reuse the text path rather than duplicate it.
        Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::UNKNOWN => {
            let text = decode_utf8_param(bytes, index)?;
            pgwire_text_to_param(text, pg_type, index)
        }
        Type::NUMERIC => decode_binary::<rust_decimal::Decimal>(bytes, pg_type, index)
            .map(nodedb_sql::ParamValue::Decimal),
        Type::TIMESTAMP => binary_timestamp(bytes, index).map(nodedb_sql::ParamValue::Timestamp),
        Type::TIMESTAMPTZ => {
            binary_timestamp(bytes, index).map(nodedb_sql::ParamValue::Timestamptz)
        }
        Type::UUID => binary_uuid(bytes, index).map(nodedb_sql::ParamValue::Uuid),
        Type::BYTEA => Ok(nodedb_sql::ParamValue::Bytes(bytes.to_vec())),
        Type::JSON => binary_json(bytes, false, index),
        Type::JSONB => binary_json(bytes, true, index),
        Type::INTERVAL => binary_interval(bytes, index).map(nodedb_sql::ParamValue::Duration),
        // Every other binary type: refuse rather than silently mis-decode
        // as UTF-8 text (its bytes may happen to be valid UTF-8 without
        // being a valid text representation of the type).
        _ => Err(binary_unsupported_error(pg_type.name(), index)),
    }
}

/// Decode a parameter's raw bytes as UTF-8 text, mapping a decode failure to
/// a typed pgwire error (SQLSTATE 22021 - character_not_in_repertoire).
/// Shared by the text-format path and the binary TEXT/VARCHAR/BPCHAR/UNKNOWN
/// arm, whose wire bytes are already the text representation.
fn decode_utf8_param(bytes: &[u8], index: usize) -> PgWireResult<&str> {
    std::str::from_utf8(bytes).map_err(|_| {
        pg_error(
            "22021",
            format!("invalid UTF-8 in parameter ${}", index + 1),
        )
    })
}

/// The parameter an integer `n` of an `INT2`, `INT4` or `INT8` parameter
/// binds as, at that width. `n` past the width is 22003.
fn int_param(
    n: i64,
    pg_type: &Type,
    text: &str,
    index: usize,
) -> PgWireResult<nodedb_sql::ParamValue> {
    let out_of_range = |type_name: &str| {
        pg_error(
            "22003",
            format!(
                "value \"{text}\" is out of range for type {type_name} (parameter ${})",
                index + 1
            ),
        )
    };
    Ok(match *pg_type {
        Type::INT2 => {
            nodedb_sql::ParamValue::Int16(i16::try_from(n).map_err(|_| out_of_range("smallint"))?)
        }
        Type::INT4 => {
            nodedb_sql::ParamValue::Int32(i32::try_from(n).map_err(|_| out_of_range("integer"))?)
        }
        _ => nodedb_sql::ParamValue::Int64(n),
    })
}

/// Build a typed pgwire error (SQLSTATE 22P02 - invalid_text_representation)
/// for a text-format NUMERIC parameter that cannot be parsed as an exact
/// `rust_decimal::Decimal` (parse failure or magnitude beyond the 96-bit
/// mantissa). Mirrors `decode_binary`'s 22P02 wording but describes a text,
/// not binary, format failure — the two paths must not share prose.
fn numeric_text_invalid_error(index: usize) -> PgWireError {
    pg_error(
        "22P02",
        format!(
            "invalid NUMERIC text representation for parameter ${}",
            index + 1
        ),
    )
}

fn binary_unsupported_error(type_name: &str, index: usize) -> PgWireError {
    pg_error(
        "0A000",
        format!(
            "binary {type_name} parameter format is not supported for parameter ${n}; \
             use text format",
            n = index + 1
        ),
    )
}

/// Decode a binary parameter payload via `postgres_types::FromSql`, mapping
/// a decode failure to a typed pgwire error (SQLSTATE 22P02 -
/// invalid_binary_representation), never a panic.
fn decode_binary<'a, T: FromSql<'a>>(
    bytes: &'a [u8],
    pg_type: &Type,
    index: usize,
) -> PgWireResult<T> {
    T::from_sql(pg_type, bytes).map_err(|e| {
        pg_error(
            "22P02",
            format!(
                "invalid binary representation for parameter ${}: {e}",
                index + 1
            ),
        )
    })
}

/// Convert a pgwire text parameter + declared type to a typed
/// `ParamValue` for AST/DSL binding.
///
/// # Type coverage
///
/// Natively decoded: `BOOL`, `INT2`/`INT4`/`INT8`, `FLOAT4`/`FLOAT8`/
/// `NUMERIC`, `TIMESTAMP`, `TIMESTAMPTZ`, `UUID`, `BYTEA`, `TEXT`/`VARCHAR`
/// (implicit via fall-through), and `UNKNOWN` (the untyped-driver path).
///
/// # TIMESTAMP / TIMESTAMPTZ / UUID / BYTEA
///
/// Text-format parameters of these types decode to the typed `ParamValue`
/// (`Timestamp`, `Timestamptz`, `Uuid`, `Bytes`). The binder writes each as
/// a typed literal, so a schemaless field stores the typed value, never its
/// text. A BYTEA parameter reads the hex (`\x...`) or the escape form.
///
/// Like NUMERIC, a parse failure errors rather than falling back to
/// `ParamValue::Text`: text bound for a typed parameter that spells no value
/// of the type would otherwise be stored as a string. A timestamp refuses
/// with SQLSTATE 22007 (`invalid_datetime_format`), a UUID or BYTEA with
/// 22P02 (`invalid_text_representation`), PostgreSQL's codes for the same
/// input.
///
/// # NUMERIC
///
/// Text-format NUMERIC is parsed as an exact `rust_decimal::Decimal`, never a
/// lossy `f64`. Unlike every other native-type arm, a parse failure here does
/// NOT fall through to `ParamValue::Text` — `SqlValue::Decimal` is itself
/// `rust_decimal::Decimal`, so a value this parser cannot represent (parse
/// failure, or magnitude beyond the 96-bit mantissa) cannot be represented
/// anywhere downstream either, and silently passing it through as text would
/// be exactly the silent precision loss this path exists to avoid. It errors
/// with SQLSTATE 22P02, matching the binary NUMERIC path's error code (see
/// `convert_binary_param`).
///
/// # Fallback policy (catch-all arm)
///
/// `JSON` / `JSONB` text binds as the typed value it spells, and
/// `INTERVAL` text as a duration; text that spells neither is refused.
///
/// Types the bind layer does not decode natively — `DATE`, `TIME`,
/// text-format arrays, and user-defined types —
/// fall through to `ParamValue::Text(text)`. The pgwire text representation of
/// these types is well-defined and the AST bind emits it as a
/// `SingleQuotedString`. Downstream, the planner/engine type-coerces the text
/// via the same path used for literal strings in simple-query SQL. NUMERIC
/// and the typed types above are the exceptions to this policy.
///
/// Binary-format parameters are handled at a layer above this function
/// (see `convert_portal_params`); only binary TEXT/VARCHAR/BPCHAR/UNKNOWN
/// reach this function with binary-sourced bytes (which are already text).
///
/// # Why not error on unknown types
///
/// Postgres itself accepts text representations of every built-in type through
/// the extended-query protocol; refusing here would break drivers that
/// legitimately send dates/UUIDs/etc. as text.
pub(super) fn pgwire_text_to_param(
    text: &str,
    pg_type: &Type,
    index: usize,
) -> PgWireResult<nodedb_sql::ParamValue> {
    if is_tagged_type(pg_type) {
        return Err(text_tagged(index));
    }
    if let Some(member) = array_member(pg_type) {
        return text_array(text, member, index, &pgwire_text_to_param);
    }
    Ok(match *pg_type {
        Type::BOOL => {
            let lower = text.to_lowercase();
            if lower == "t" || lower == "true" || lower == "1" {
                nodedb_sql::ParamValue::Bool(true)
            } else if lower == "f" || lower == "false" || lower == "0" {
                nodedb_sql::ParamValue::Bool(false)
            } else {
                nodedb_sql::ParamValue::Text(text.to_string())
            }
        }
        // An integer parameter keeps its declared width. Text past that
        // width is 22003, as PostgreSQL's integer input refuses it.
        Type::INT2 | Type::INT4 | Type::INT8 => match text.trim().parse::<i64>() {
            Ok(n) => int_param(n, pg_type, text, index)?,
            Err(_) => nodedb_sql::ParamValue::Text(text.to_string()),
        },
        Type::FLOAT4 | Type::FLOAT8 => {
            if let Ok(f) = text.parse::<f64>() {
                nodedb_sql::ParamValue::Float64(f)
            } else {
                nodedb_sql::ParamValue::Text(text.to_string())
            }
        }
        Type::NUMERIC => {
            // Parse NUMERIC as exact Decimal, not lossy f64. Unlike every
            // other arm here, a parse failure errors rather than falling
            // back to ParamValue::Text — Decimal is the terminal
            // representation, so anything it can't parse can't be
            // represented downstream either.
            let d = rust_decimal::Decimal::from_str_exact(text)
                .map_err(|_| numeric_text_invalid_error(index))?;
            nodedb_sql::ParamValue::Decimal(d)
        }
        Type::TIMESTAMP => {
            nodedb_sql::ParamValue::Timestamp(text_timestamp(text, "timestamp", index)?)
        }
        Type::TIMESTAMPTZ => nodedb_sql::ParamValue::Timestamptz(text_timestamp(
            text,
            "timestamp with time zone",
            index,
        )?),
        Type::UUID => nodedb_sql::ParamValue::Uuid(text_uuid(text, index)?),
        Type::BYTEA => nodedb_sql::ParamValue::Bytes(text_bytea(text, index)?),
        Type::JSON | Type::JSONB => text_json(text, index)?,
        Type::INTERVAL => nodedb_sql::ParamValue::Duration(text_interval(text, index)?),
        // Text-passthrough types: wire-format text is already the
        // canonical representation. Engine performs type coercion.
        _ => nodedb_sql::ParamValue::Text(text.to_string()),
    })
}

#[cfg(test)]
#[path = "param_bind_tests.rs"]
mod tests;
