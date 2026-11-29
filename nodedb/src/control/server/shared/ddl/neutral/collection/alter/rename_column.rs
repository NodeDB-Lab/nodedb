// SPDX-License-Identifier: BUSL-1.1

//! `ALTER COLLECTION <name> RENAME COLUMN <old> TO <new>` — rename a
//! column in a strict-document collection's schema.
//!
//! The result type is the protocol-neutral [`DdlResult`] / [`DdlError`]. The
//! duplicate-name guard, positional rename + version bump, persist, and
//! audit run here, and the command tag is `ALTER COLLECTION`.

use nodedb_types::DatabaseId;

use crate::control::security::audit::AuditEvent;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::result::{DdlError, DdlResult};
use crate::control::state::SharedState;

use super::strict_schema::{
    load_strict_collection, persist_schema_change, rename_field, write_schema_back,
};
use super::support::{err, status};
use super::vector_model::move_vector_model_row;

/// Whether renaming the key column to `new_name` repairs a collection whose
/// stored key name and declared key name already differ, instead of
/// introducing a new split. `declared_primary_key` is the schema's declared
/// key name, `None` for a keyless collection that keys on
/// [`nodedb_types::ROWID_COLUMN`].
fn restores_key_name(declared_primary_key: Option<&str>, new_name: &str) -> bool {
    match declared_primary_key {
        Some(key) => key.eq_ignore_ascii_case(new_name),
        None => new_name.eq_ignore_ascii_case(nodedb_types::ROWID_COLUMN),
    }
}

/// The canonical spelling a repair rename restores: the declared key name,
/// or [`nodedb_types::ROWID_COLUMN`] for a keyless collection.
fn canonical_key_name(declared_primary_key: Option<&str>) -> String {
    declared_primary_key
        .map(str::to_string)
        .unwrap_or_else(|| nodedb_types::ROWID_COLUMN.to_string())
}

/// ALTER COLLECTION <name> RENAME COLUMN <old_name> TO <new_name>
pub(super) async fn alter_collection_rename_column(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    name: &str,
    old_name: &str,
    new_name: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    let tenant_id = identity.tenant_id;

    let (coll, mut schema) = load_strict_collection(
        state,
        database_id,
        tenant_id.as_u64(),
        name,
        "RENAME COLUMN",
    )?;

    if schema
        .columns
        .iter()
        .any(|c| c.name.eq_ignore_ascii_case(new_name))
    {
        return Err(err(
            "42P07",
            format!("column '{new_name}' already exists on '{name}'"),
        ));
    }

    let col = schema
        .columns
        .iter_mut()
        .find(|c| c.name.eq_ignore_ascii_case(old_name))
        .ok_or_else(|| {
            err(
                "42703",
                format!("column '{old_name}' does not exist on '{name}'"),
            )
        })?;
    // Writes, point reads and the stored row keys bind the declared key name
    // (or, with no declared key, the fixed `_rowid` name), which a column
    // rename does not carry along. Renaming the key column back to that
    // name repairs a collection whose two names already differ.
    let restores_declared_key = restores_key_name(coll.declared_primary_key.as_deref(), new_name);
    if col.primary_key && !restores_declared_key {
        return Err(err(
            "0A000",
            format!("cannot rename primary key column '{old_name}' of '{name}'"),
        ));
    }
    // A repair rename matches case-insensitively, but the duplicate-name
    // guard above and every later lookup compare by the canonical spelling.
    // Store that spelling, not whatever case the caller typed, so a second
    // repair rename does not fail the duplicate check against itself.
    col.name = if restores_declared_key {
        canonical_key_name(coll.declared_primary_key.as_deref())
    } else {
        new_name.to_string()
    };
    schema.version = schema.version.saturating_add(1);

    let mut updated = coll;
    write_schema_back(&mut updated, schema)?;
    rename_field(&mut updated, old_name, new_name);
    persist_schema_change(state, &updated).await?;

    // The embedding-model row is keyed by column name, so it stays under the
    // old name unless the rename moves it.
    move_vector_model_row(
        state,
        database_id,
        tenant_id.as_u64(),
        name,
        old_name,
        new_name,
    )
    .await?;

    state.audit_record(
        AuditEvent::AdminAction,
        Some(tenant_id),
        &identity.username,
        &format!("ALTER COLLECTION '{name}' RENAME COLUMN '{old_name}' TO '{new_name}'"),
    );

    Ok(status("ALTER COLLECTION"))
}

#[cfg(test)]
mod tests {
    use super::{canonical_key_name, restores_key_name};

    #[test]
    fn a_declared_key_name_restores_case_insensitively() {
        assert!(restores_key_name(Some("id"), "ID"));
        assert!(restores_key_name(Some("id"), "id"));
    }

    #[test]
    fn a_keyless_collection_restores_only_rowid() {
        assert!(restores_key_name(None, "_rowid"));
        assert!(restores_key_name(None, "_ROWID"));
        assert!(!restores_key_name(None, "rid"));
    }

    #[test]
    fn an_unrelated_new_name_does_not_restore() {
        assert!(!restores_key_name(Some("id"), "other"));
    }

    #[test]
    fn canonical_key_name_prefers_the_declared_spelling() {
        assert_eq!(canonical_key_name(Some("ID")), "ID");
        assert_eq!(canonical_key_name(None), nodedb_types::ROWID_COLUMN);
    }
}
