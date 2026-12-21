// SPDX-License-Identifier: BUSL-1.1

//! Declared type spellings resolved to a `ColumnType` for CONVERT COLLECTION.
//!
//! Two mappers share one resolver: the column-definition mapper reads the
//! spelling an author wrote in the statement, the typeguard mapper reads the
//! spelling a guard declared. Both answer through
//! `nodedb_sql::parser::type_expr::parse_type_expr`'s resolver, so one
//! spelling resolves to one type on every path.

use super::super::super::result::DdlError;
use super::support::err;

/// Resolve a declared type spelling to a `ColumnType`.
///
/// The whole spelling resolves, so `TIMESTAMP WITH TIME ZONE` keeps the zone
/// the author wrote and `TIMESTAMP GARBAGE` names no type at all.
///
/// This is the parser `nodedb_sql::parser::type_expr::parse_type_expr`
/// resolves the same text through, so a spelling added there reaches both
/// CONVERT mappers with no edit here.
fn resolve_declared_type(
    declared: &str,
) -> Result<nodedb_types::columnar::ColumnType, nodedb_types::columnar::ColumnTypeParseError> {
    declared.trim().parse()
}

/// Map a declared SQL type spelling to a `ColumnType`.
///
/// The spelling resolves through [`resolve_declared_type`].
///
/// `BINARY` resolves ahead of that call. It is a CONVERT-only spelling for
/// `ColumnType::Bytes` that the shared parser rejects.
///
/// A spelling the shared parser rejects raises `42601`, and an out-of-range
/// `DECIMAL(p,s)` typmod raises `22023`. The author names the stored column
/// type, so an unresolvable spelling must never become `ColumnType::String`.
pub(super) fn sql_type_to_column_type(
    sql_type: &str,
) -> Result<nodedb_types::columnar::ColumnType, DdlError> {
    use nodedb_types::columnar::ColumnType;

    let declared = sql_type.trim();
    if declared.eq_ignore_ascii_case("BINARY") {
        return Ok(ColumnType::Bytes);
    }
    resolve_declared_type(declared)
        .map_err(|e| err(e.sqlstate(), format!("column type '{declared}': {e}")))
}

/// Map a typeguard type expression string to a `ColumnType`.
///
/// Union and generic wrappers reduce to their leaf spelling first. The leaf
/// then resolves through [`resolve_declared_type`], apart from the one
/// typeguard-only spelling named below.
///
/// A leaf the shared parser rejects raises `42601`. The guard declares what
/// the column holds, so an unresolvable leaf must never become
/// `ColumnType::String`.
pub(super) fn typeguard_type_to_column_type(
    type_expr: &str,
) -> Result<nodedb_types::columnar::ColumnType, DdlError> {
    use nodedb_types::columnar::ColumnType;

    // Strip union types — take the first non-NULL type.
    let base = type_expr
        .split('|')
        .map(|s| s.trim())
        .find(|s| !s.eq_ignore_ascii_case("NULL"))
        .unwrap_or(type_expr)
        .to_uppercase();

    // Strip generic parameters: ARRAY<STRING> → ARRAY, SET<INT> → SET.
    let base = base.split('<').next().unwrap_or(&base).trim();

    // `OBJECT` is a typeguard-only keyword. It names a field holding a nested
    // map, has no declared-DDL spelling, and stores as inline MessagePack.
    if base.eq_ignore_ascii_case("OBJECT") {
        return Ok(ColumnType::Json);
    }

    // Every other spelling resolves through the one shared parser, so a
    // spelling added there reaches typeguard conversion with no edit here.
    resolve_declared_type(base).map_err(|e| err("42601", format!("type guard type '{base}': {e}")))
}

#[cfg(test)]
#[path = "type_map_tests.rs"]
mod tests;
