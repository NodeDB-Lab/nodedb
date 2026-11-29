// SPDX-License-Identifier: BUSL-1.1

//! `ALTER ... ADD COLUMN` on a schemaless document collection.
//!
//! The column is recorded the way `CREATE COLLECTION` records a declared
//! column:
//! - its declared text in `fields`
//! - one generated field definition for a `GENERATED ALWAYS AS (...)` clause
//!
//! Every reader of a schemaless collection derives from those two lists:
//! - the planner's column list and DEFAULT
//! - the Data Plane's declared-type coercion and generated columns
//! - describe and `information_schema` output
//! - the Lite sync descriptor
//!
//! A document written before the column existed holds no value for it. It
//! reads the column as NULL.

use nodedb_types::columnar::ColumnDef;

use crate::control::security::catalog::StoredCollection;
use crate::control::server::shared::ddl::neutral::collection::create::build::schemaless_generated_fields;
use crate::control::server::shared::ddl::result::DdlError;

use super::strict_schema::add_field;
use super::support::err;

/// Add `column`, declared as `declared_type`, to the schemaless collection
/// `coll`.
///
/// `declared_type` is the text after the column name, modifiers included:
/// the same text CREATE records for a column.
pub(super) fn add_schemaless_column(
    coll: StoredCollection,
    column: &ColumnDef,
    declared_type: &str,
) -> Result<StoredCollection, DdlError> {
    // A vector-primary collection stores tagged metadata sidecars, not field
    // maps. Its payload columns are fixed by `payload_indexes` at CREATE.
    if coll.vector_primary.is_some() {
        return Err(err(
            "0A000",
            "ALTER ADD COLUMN is not supported on a vector-primary collection",
        ));
    }
    // A document's identity is keyed at CREATE. A key column added later
    // leaves every stored document keyed by the old identity.
    if column.primary_key {
        return Err(err(
            "0A000",
            format!(
                "ALTER ADD COLUMN '{}': a PRIMARY KEY column is declared at CREATE, \
                 never added to a schemaless collection",
                column.name
            ),
        ));
    }
    let declared_twice = coll
        .fields
        .iter()
        .map(|(name, _)| name.as_str())
        .chain(coll.field_defs.iter().map(|def| def.name.as_str()))
        .any(|name| name.eq_ignore_ascii_case(&column.name));
    if declared_twice {
        return Err(err(
            "42P07",
            format!("column '{}' already exists", column.name),
        ));
    }

    // The caller refuses a generated column on a CRDT collection.
    let declared = [(column.name.clone(), declared_type.to_string())];
    let field_defs = schemaless_generated_fields(&coll.collection_type, &declared)?;

    let mut updated = coll;
    add_field(&mut updated, &column.name, declared_type);
    updated.field_defs.extend(field_defs);
    Ok(updated)
}
