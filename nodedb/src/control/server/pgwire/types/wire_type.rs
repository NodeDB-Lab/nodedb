// SPDX-License-Identifier: BUSL-1.1

//! The pgwire wire type of each result column type: its PostgreSQL type,
//! and the format its cells travel in.
//!
//! Every result path builds its RowDescription and its cell bytes from these
//! functions, so a column's advertised format always matches its bytes.

use pgwire::api::Type;
use pgwire::api::portal::Format;
use pgwire::api::results::{FieldFormat, FieldInfo};

use crate::control::server::response_shape::types::DdlColType;

/// The result formats of a statement that requests text for every column,
/// as the simple-query protocol does.
pub static TEXT_RESULTS: Format = Format::UnifiedText;

/// The PostgreSQL type a column of type `ct` advertises.
pub fn pg_type(ct: DdlColType) -> Type {
    match ct {
        DdlColType::Text => Type::TEXT,
        DdlColType::Int8 => Type::INT8,
        DdlColType::Int4 => Type::INT4,
        DdlColType::Int2 => Type::INT2,
        DdlColType::Float8 => Type::FLOAT8,
        DdlColType::Float4 => Type::FLOAT4,
        DdlColType::Bool => Type::BOOL,
        DdlColType::Bytea => Type::BYTEA,
        DdlColType::Json => Type::JSON,
        DdlColType::Jsonb => Type::JSONB,
        DdlColType::Timestamp => Type::TIMESTAMP,
        DdlColType::Timestamptz => Type::TIMESTAMPTZ,
        DdlColType::Varchar => Type::VARCHAR,
        DdlColType::Float4Array => Type::FLOAT4_ARRAY,
        DdlColType::Float8Array => Type::FLOAT8_ARRAY,
        DdlColType::Numeric => Type::NUMERIC,
        DdlColType::Uuid => Type::UUID,
    }
}

/// Whether a column of type `ct` travels in binary when the client asks for
/// binary.
///
/// The integers, floats, `bool` and the timestamps have a PostgreSQL binary
/// form. `text` and `varchar` binary bytes are their text bytes. Every other
/// type travels in PostgreSQL text form: `bytea` as `\x` hex, `numeric`,
/// `uuid`, `json`, `jsonb`, and arrays as `{...}` literals. Its
/// RowDescription field carries format code 0, so a client that reads format
/// codes decodes text. A client that does not read them decodes these types
/// as text by this rule.
pub fn binary_capable(ct: DdlColType) -> bool {
    match ct {
        DdlColType::Int8
        | DdlColType::Int4
        | DdlColType::Int2
        | DdlColType::Float8
        | DdlColType::Float4
        | DdlColType::Bool
        | DdlColType::Timestamp
        | DdlColType::Timestamptz
        | DdlColType::Text
        | DdlColType::Varchar => true,
        DdlColType::Bytea
        | DdlColType::Json
        | DdlColType::Jsonb
        | DdlColType::Float4Array
        | DdlColType::Float8Array
        | DdlColType::Numeric
        | DdlColType::Uuid => false,
    }
}

/// The format the client requested for result column `idx`.
///
/// A Bind with fewer format codes than result columns leaves the remaining
/// columns in text. `Format::format_for` indexes its codes unchecked, so it
/// is not called for `Individual`.
pub fn requested_format(requested: &Format, idx: usize) -> FieldFormat {
    match requested {
        Format::Individual(codes) => codes
            .get(idx)
            .map_or(FieldFormat::Text, |code| FieldFormat::from(*code)),
        Format::UnifiedText => FieldFormat::Text,
        Format::UnifiedBinary => FieldFormat::Binary,
    }
}

/// The format a cell of type `ct` travels in when the client asked for
/// `format`: binary only for a binary-capable type, text otherwise.
pub fn effective_format(ct: DdlColType, format: FieldFormat) -> FieldFormat {
    if format == FieldFormat::Binary && binary_capable(ct) {
        FieldFormat::Binary
    } else {
        FieldFormat::Text
    }
}

/// The format result column `idx` of type `ct` travels in under the
/// client's `requested` result formats.
pub fn result_format(ct: DdlColType, requested: &Format, idx: usize) -> FieldFormat {
    effective_format(ct, requested_format(requested, idx))
}

/// The RowDescription field of result column `name` of type `ct`. The
/// field's format is `format` for a binary-capable type and text otherwise.
pub fn result_field(name: &str, ct: DdlColType, format: FieldFormat) -> FieldInfo {
    FieldInfo::new(
        name.to_owned(),
        None,
        None,
        pg_type(ct),
        effective_format(ct, format),
    )
}

/// The RowDescription of the result columns `columns` (name and type) under
/// the client's `requested` result formats.
pub fn result_fields<'a>(
    columns: impl IntoIterator<Item = (&'a str, DdlColType)>,
    requested: &Format,
) -> Vec<FieldInfo> {
    columns
        .into_iter()
        .enumerate()
        .map(|(idx, (name, ct))| result_field(name, ct, result_format(ct, requested, idx)))
        .collect()
}

#[cfg(test)]
#[path = "wire_type_tests.rs"]
mod tests;
