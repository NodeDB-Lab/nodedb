// SPDX-License-Identifier: BUSL-1.1

//! The source collection's primary key, carried onto a converted schema.
//!
//! A conversion keeps every row's client-visible identity, so the converted
//! schema is keyed by the column the source keyed its rows by.

use nodedb_types::columnar::{ColumnDef, ColumnType};
use nodedb_types::{CollectionType, DEFAULT_IDENTITY_COLUMN, DocumentMode, ROWID_COLUMN};

use super::super::super::result::DdlError;
use super::support::err;

/// The key column of a KV collection whose schema marks none.
const KV_KEY_COLUMN: &str = "key";

/// The column a source row's client-visible identity lives in.
///
/// A strict collection keys by its schema's primary key, which is the system
/// `_rowid` when none was declared. A KV collection keys by its schema's
/// primary key, else `key`. A schemaless collection keys by its declared
/// primary key, else `id`.
pub(super) fn source_key(collection_type: &CollectionType, declared: Option<&str>) -> String {
    let schema_key = |columns: &[ColumnDef]| {
        columns
            .iter()
            .find(|c| c.primary_key)
            .map(|c| c.name.clone())
    };
    match collection_type {
        CollectionType::Document(DocumentMode::Strict(schema)) => {
            schema_key(&schema.columns).unwrap_or_else(|| ROWID_COLUMN.to_string())
        }
        CollectionType::KeyValue(config) => {
            schema_key(&config.schema.columns).unwrap_or_else(|| KV_KEY_COLUMN.to_string())
        }
        CollectionType::Document(DocumentMode::Schemaless) | CollectionType::Columnar(_) => {
            declared.unwrap_or(DEFAULT_IDENTITY_COLUMN).to_string()
        }
    }
}

/// Key the converted schema by `key`, so every row keeps its identity.
///
/// `explicit` is whether the author wrote the column list. A written list must
/// name the key and must not key on another column. A system row id carries no
/// client identity, so a list may omit it or key on a column of its own. A
/// schema derived from typeguards gains the key column when no guard names it.
///
/// Both refusals raise SQLSTATE `42601`, naming the source key.
pub(super) fn bind_source_key(
    columns: &mut Vec<ColumnDef>,
    key: &str,
    explicit: bool,
) -> Result<(), DdlError> {
    if let Some(other) = columns.iter().find(|c| c.primary_key && c.name != key) {
        if key == ROWID_COLUMN {
            return Ok(());
        }
        return Err(err(
            "42601",
            format!(
                "CONVERT keeps the source primary key '{key}'; the column list keys on '{}'",
                other.name
            ),
        ));
    }
    if let Some(column) = columns.iter_mut().find(|c| c.name == key) {
        column.primary_key = true;
        column.nullable = false;
        return Ok(());
    }
    if explicit && key != ROWID_COLUMN {
        return Err(err(
            "42601",
            format!("CONVERT keeps the source primary key '{key}'; add '{key}' to the column list"),
        ));
    }
    let key_type = if key == ROWID_COLUMN {
        ColumnType::Int64
    } else {
        ColumnType::String
    };
    columns.insert(0, ColumnDef::required(key, key_type).with_primary_key());
    Ok(())
}

#[cfg(test)]
#[path = "source_key_tests.rs"]
mod tests;
