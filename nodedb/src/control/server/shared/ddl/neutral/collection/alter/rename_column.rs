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

use super::dependent_guard::reject_if_column_has_dependents;
use super::strict_schema::{
    load_strict_collection, persist_schema_change, rename_field, write_schema_back,
};
use super::support::{err, status};
use super::vector_model::move_vector_model_row;

/// The key spelling a repair rename of a key column to `new_name` restores,
/// or `None` when the rename restores nothing. A repair gives a key column
/// back the key name that writes bind: a declared key name, or
/// [`nodedb_types::ROWID_COLUMN`] for a keyless collection.
///
/// `key_position` is the renamed column's place among the schema's key
/// columns. A key column restores only the declared name at its own place, so
/// a composite key's columns cannot swap names.
fn restored_key_name(declared: &[String], key_position: usize, new_name: &str) -> Option<String> {
    let matches = |key: &str| key.eq_ignore_ascii_case(new_name);
    if declared.is_empty() {
        return matches(nodedb_types::ROWID_COLUMN).then(|| nodedb_types::ROWID_COLUMN.to_string());
    }
    declared
        .get(key_position)
        .filter(|key| matches(key))
        .cloned()
}

/// Whether `name` is a name writes bind to the primary key: a declared key
/// name, or [`nodedb_types::ROWID_COLUMN`] for a keyless collection. Only a
/// key column can take it.
fn is_reserved_key_name(declared: &[String], name: &str) -> bool {
    if declared.is_empty() {
        return name.eq_ignore_ascii_case(nodedb_types::ROWID_COLUMN);
    }
    declared.iter().any(|key| key.eq_ignore_ascii_case(name))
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

    let key_position = schema
        .columns
        .iter()
        .filter(|c| c.primary_key)
        .position(|c| c.name.eq_ignore_ascii_case(old_name));
    let idx = schema
        .columns
        .iter()
        .position(|c| c.name.eq_ignore_ascii_case(old_name))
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
    let is_key = schema.columns[idx].primary_key;
    let restored = match key_position {
        Some(position) if is_key => {
            restored_key_name(&coll.declared_primary_key, position, new_name)
        }
        _ => None,
    };
    if is_key && restored.is_none() {
        return Err(err(
            "0A000",
            format!("cannot rename primary key column '{old_name}' of '{name}'"),
        ));
    }
    // A column outside the key cannot take a name that writes bind to the key,
    // or it would block the repair of the key column.
    if !is_key && is_reserved_key_name(&coll.declared_primary_key, new_name) {
        return Err(err(
            "0A000",
            format!("column name '{new_name}' is reserved for the primary key of '{name}'"),
        ));
    }
    reject_if_column_has_dependents(
        state,
        database_id,
        tenant_id.as_u64(),
        &coll,
        &schema,
        old_name,
        "rename",
    )?;
    // A repair rename matches case-insensitively, but the duplicate-name
    // guard above and every later lookup compare by the canonical spelling.
    // Store that spelling, not whatever case the caller typed, so a second
    // repair rename does not fail the duplicate check against itself.
    schema.columns[idx].name = restored.unwrap_or_else(|| new_name.to_string());
    let canonical = schema.columns[idx].name.clone();
    schema.version = schema.version.saturating_add(1);

    let mut updated = coll;
    write_schema_back(&mut updated, schema)?;
    rename_field(&mut updated, old_name, &canonical);
    persist_schema_change(state, &updated).await?;

    // The embedding-model row is keyed by column name, so it stays under the
    // old name unless the rename moves it.
    move_vector_model_row(
        state,
        database_id,
        tenant_id.as_u64(),
        name,
        old_name,
        &canonical,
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
    use super::{is_reserved_key_name, restored_key_name};

    fn keys(names: &[&str]) -> Vec<String> {
        names.iter().map(ToString::to_string).collect()
    }

    #[test]
    fn a_declared_key_name_restores_in_its_declared_spelling() {
        let declared = keys(&["ID"]);
        assert_eq!(restored_key_name(&declared, 0, "id").as_deref(), Some("ID"));
        assert_eq!(restored_key_name(&declared, 0, "other"), None);
    }

    #[test]
    fn a_keyless_collection_restores_only_rowid() {
        let rowid = Some(nodedb_types::ROWID_COLUMN);
        assert_eq!(restored_key_name(&[], 0, "_ROWID").as_deref(), rowid);
        assert_eq!(restored_key_name(&[], 0, "rid"), None);
    }

    #[test]
    fn a_composite_key_column_restores_only_its_own_place() {
        let declared = keys(&["a", "b"]);
        assert_eq!(restored_key_name(&declared, 1, "b").as_deref(), Some("b"));
        assert_eq!(restored_key_name(&declared, 1, "a"), None);
    }

    #[test]
    fn only_a_key_name_is_reserved_for_the_key() {
        assert!(is_reserved_key_name(&keys(&["id"]), "ID"));
        assert!(is_reserved_key_name(&keys(&["a", "b"]), "b"));
        assert!(!is_reserved_key_name(&keys(&["id"]), "name"));
        assert!(!is_reserved_key_name(&keys(&["id"]), "_rowid"));
        assert!(is_reserved_key_name(&[], "_RowId"));
        assert!(!is_reserved_key_name(&[], "id"));
    }
}
