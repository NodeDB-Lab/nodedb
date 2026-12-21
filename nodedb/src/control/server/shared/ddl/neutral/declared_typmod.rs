// SPDX-License-Identifier: BUSL-1.1

//! DDL-time gate for a declared `DECIMAL(p,s)` typmod.
//!
//! A schemaless or key-value collection keeps each declared column type as
//! text. Without this gate, `DECIMAL(1001,0)` is accepted there and the
//! column then reads as an unknown type. The gate runs on every engine's
//! `CREATE` path and on `ALTER ADD COLUMN`, so all engines refuse the same
//! declarations.
//!
//! An out-of-range precision or scale is refused with SQLSTATE `22023`, as
//! PostgreSQL refuses it. A malformed parameter list is refused with `42601`.

use nodedb_types::columnar::{ColumnType, ColumnTypeParseError};

use super::super::result::DdlError;

/// Refuse every column whose declared type is a `DECIMAL` or `NUMERIC` with
/// an invalid typmod.
///
/// Each pair carries a column name and its declared type text, modifiers
/// included.
pub(super) fn validate_declared_typmods(columns: &[(String, String)]) -> Result<(), DdlError> {
    for (column, declared_type) in columns {
        validate_declared_typmod(column, declared_type)?;
    }
    Ok(())
}

/// Refuse one column whose declared type is a `DECIMAL` or `NUMERIC` with an
/// invalid typmod.
///
/// Every other parse error is left to the engine's own schema builder. A
/// schemaless column can name a custom type this parser does not know.
pub(super) fn validate_declared_typmod(column: &str, declared_type: &str) -> Result<(), DdlError> {
    let Err(error) = ColumnType::parse_declared_type(declared_type) else {
        return Ok(());
    };
    if matches!(
        error,
        ColumnTypeParseError::InvalidDecimalTypmod(_)
            | ColumnTypeParseError::InvalidDecimalParams(_)
    ) {
        return Err(DdlError::new(
            error.sqlstate(),
            format!("column '{column}': {error}"),
        ));
    }
    Ok(())
}

#[cfg(test)]
#[path = "declared_typmod_tests.rs"]
mod tests;
