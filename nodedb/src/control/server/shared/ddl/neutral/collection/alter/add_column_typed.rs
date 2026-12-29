// SPDX-License-Identifier: BUSL-1.1

//! `ALTER ... ADD COLUMN` on a collection with a typed `StrictSchema`: a
//! strict document collection and a key-value collection.
//!
//! The column is appended with `added_at_version` set to the bumped
//! `schema.version`. A strict Binary Tuple written at an older version reads
//! the column as its backfill, the DEFAULT evaluated once by the ALTER, or
//! NULL without one. A key-value body is a map
//! of its value columns, so a body written before the column existed holds no
//! value for it and reads it as NULL.

use nodedb_types::columnar::{ColumnDef, StrictSchema};

use crate::control::security::catalog::StoredCollection;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::result::DdlError;
use crate::control::state::SharedState;

use super::added_backfill::{encode_backfill, evaluate_backfill};
use super::strict_schema::{add_field, stored_strict_schema, write_schema_back};
use super::support::err;

/// Add `column` to the strict document collection `coll`.
///
/// `declared_type` is the declared text `fields` records beside the schema
/// column. Catalog introspection reads the numeric width from it.
///
/// The DEFAULT is evaluated once here and stored as the column's backfill.
/// A tuple written before the column reads that value: `DEFAULT now()`
/// reads the ALTER's instant. A DEFAULT that mints a value per row is
/// refused with `0A000`.
pub(super) fn add_strict_column(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    coll: StoredCollection,
    mut column: ColumnDef,
    declared_type: &str,
) -> Result<StoredCollection, DdlError> {
    let mut schema = stored_strict_schema(&coll)?;
    let backfill = evaluate_backfill(state, identity, &coll, &column, declared_type)?;
    column.backfill = encode_backfill(&coll, &column.name, backfill.as_ref())?;
    let column_name = column.name.clone();
    append_versioned(&mut schema, column)?;
    let mut updated = coll;
    write_schema_back(&mut updated, schema)?;
    add_field(&mut updated, &column_name, declared_type);
    Ok(updated)
}

/// Add `column` to the key-value collection `coll`, whose value columns are
/// `config.schema`.
pub(super) fn add_kv_column(
    coll: StoredCollection,
    mut config: nodedb_types::KvConfig,
    column: ColumnDef,
    declared_type: &str,
) -> Result<StoredCollection, DdlError> {
    // The primary key column is the hash key every stored entry is filed
    // under. A second key column leaves no entry addressable by it.
    if column.primary_key {
        return Err(err(
            "0A000",
            format!(
                "ALTER ADD COLUMN '{}': a key-value collection's PRIMARY KEY is declared at \
                 CREATE, never added",
                column.name
            ),
        ));
    }
    let column_name = column.name.clone();
    append_versioned(&mut config.schema, column)?;
    // CREATE records the whole config in `timeseries_config`.
    let config_json = sonic_rs::to_string(&config).map_err(|e| {
        DdlError::internal(format!(
            "config of key-value collection '{}' does not serialize: {e}",
            coll.name
        ))
    })?;
    let mut updated = coll;
    updated.collection_type = nodedb_types::CollectionType::KeyValue(config);
    updated.timeseries_config = Some(config_json);
    add_field(&mut updated, &column_name, declared_type);
    Ok(updated)
}

/// Append `column` to `schema` at the next schema version.
fn append_versioned(schema: &mut StrictSchema, mut column: ColumnDef) -> Result<(), DdlError> {
    if schema
        .columns
        .iter()
        .any(|c| c.name.eq_ignore_ascii_case(&column.name))
    {
        return Err(err(
            "42P07",
            format!("column '{}' already exists", column.name),
        ));
    }
    let new_version = schema.version.saturating_add(1);
    column.added_at_version = new_version;
    schema.columns.push(column);
    schema.version = new_version;
    Ok(())
}
