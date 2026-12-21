// SPDX-License-Identifier: BUSL-1.1

//! Name / flag validation for `build_and_persist`: collection-name shape,
//! the `WITH (crdt=...)` boolean, and `SIGNED_DELTAS` ⇒ CRDT + authenticated
//! WAL.

use nodedb_types::DatabaseId;

use crate::control::security::catalog::StoredCollection;
use crate::control::security::catalog::auth_types::object_type;
use crate::control::security::identity::{AuthenticatedIdentity, Role};
use crate::control::state::SharedState;

use super::super::super::super::result::DdlError;

pub(super) fn err(sqlstate: &str, message: String) -> DdlError {
    DdlError::new(sqlstate, message)
}

/// Require the caller to own the soft-dropped collection (or hold
/// `Role::TenantAdmin` / superuser status) before a re-`CREATE` purges its
/// still-recoverable storage. Applies in every `ddl_authorization` mode so even
/// in `open` mode one user cannot destroy another user's dropped collection.
pub(super) fn authorize_dropped_collection_replace(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    existing: &StoredCollection,
    label: &str,
) -> Result<(), DdlError> {
    if identity.is_superuser || identity.has_role(&Role::TenantAdmin) {
        return Ok(());
    }
    let registered_owner = state.permissions.get_owner(
        object_type::COLLECTION,
        database_id.as_u64(),
        identity.tenant_id,
        &existing.name,
    );
    let is_owner = registered_owner
        .as_deref()
        .unwrap_or(existing.owner.as_str())
        == identity.username;
    if is_owner {
        return Ok(());
    }
    Err(err(
        "42501",
        format!(
            "permission denied: only the dropped {label}'s owner, superuser, or tenant_admin can \
             replace '{}'",
            existing.name
        ),
    ))
}

/// Declare the hash-chain system columns on a strict `HASH_CHAIN` collection.
///
/// A strict row stores only declared columns, and the chain writes
/// `_chain_hash` and `_chain_seq` into every row. They are nullable because a
/// transaction encodes its staged rows before the install links them. A user
/// column with either name is refused. Other collection types are unchanged.
pub(super) fn declare_hash_chain_columns(
    collection_type: &mut nodedb_types::CollectionType,
    hash_chain: bool,
) -> Result<(), DdlError> {
    use crate::types::hash_chain::{CHAIN_HASH_FIELD, CHAIN_SEQ_FIELD};
    use nodedb_types::columnar::{ColumnDef, ColumnType};

    let nodedb_types::CollectionType::Document(nodedb_types::DocumentMode::Strict(schema)) =
        collection_type
    else {
        return Ok(());
    };
    if !hash_chain {
        return Ok(());
    }
    if let Some(column) = schema
        .columns
        .iter()
        .find(|column| column.name == CHAIN_HASH_FIELD || column.name == CHAIN_SEQ_FIELD)
    {
        return Err(err(
            "42939",
            format!(
                "column '{}' is a hash-chain system column; HASH_CHAIN declares it",
                column.name
            ),
        ));
    }
    schema
        .columns
        .push(ColumnDef::nullable(CHAIN_HASH_FIELD, ColumnType::String));
    schema
        .columns
        .push(ColumnDef::nullable(CHAIN_SEQ_FIELD, ColumnType::Int64));
    Ok(())
}

/// Parse a `WITH (crdt=...)` option value as a boolean, accepting
/// `"true"`/`"false"` case-insensitively. Any other value is a
/// user error surfaced as a typed DDL error (SQLSTATE 42601).
fn parse_crdt_flag(value: &str) -> Result<bool, DdlError> {
    match value.trim() {
        v if v.eq_ignore_ascii_case("true") => Ok(true),
        v if v.eq_ignore_ascii_case("false") => Ok(false),
        other => Err(err(
            "42601",
            format!("invalid value for WITH (crdt=...): '{other}'; expected 'true' or 'false'"),
        )),
    }
}

/// Resolve the CRDT storage flag from the `WITH (...)` option list.
///
/// A missing `crdt` option defaults to `false`. CRDT (Loro) storage is a
/// document-engine capability, so `crdt=true` is rejected with SQLSTATE
/// 42601 on any non-document collection rather than persisting a flag no
/// engine will honor.
pub(super) fn resolve_crdt_flag(
    options: &[(String, String)],
    collection_type: &nodedb_types::CollectionType,
) -> Result<bool, DdlError> {
    let crdt = match options.iter().find(|(k, _)| k.eq_ignore_ascii_case("crdt")) {
        Some((_, v)) => parse_crdt_flag(v)?,
        None => false,
    };
    if crdt && !matches!(collection_type, nodedb_types::CollectionType::Document(_)) {
        return Err(err(
            "42601",
            "WITH (crdt=true) is only supported on document collections".to_string(),
        ));
    }
    Ok(crdt)
}

pub(super) fn validate_crdt_signing_storage(
    signing_required: bool,
    crdt: bool,
    wal_authenticated: bool,
) -> Result<(), DdlError> {
    if signing_required && !crdt {
        return Err(err(
            "42601",
            "SIGNED_DELTAS requires WITH (crdt=true)".to_string(),
        ));
    }
    if signing_required && !wal_authenticated {
        return Err(err(
            "55000",
            "SIGNED_DELTAS requires authenticated WAL encryption".to_string(),
        ));
    }
    Ok(())
}

/// Refuse `BALANCED ON (...)` on a CRDT collection because row-by-row
/// convergence cannot preserve multi-row balance invariants.
pub(super) fn validate_balanced_storage(crdt: bool, has_balanced: bool) -> Result<(), DdlError> {
    if crdt && has_balanced {
        return Err(err(
            "0A000",
            "BALANCED ON is not supported on a CRDT collection; CRDT row-by-row convergence \
             cannot preserve the multi-row BALANCED invariant"
                .to_string(),
        ));
    }
    Ok(())
}

/// Reject names that aren't `[A-Za-z0-9_-]+`. Both `collection` and
/// `table` share the rule; only the error label differs.
pub(super) fn validate_name(name: &str, label: &str) -> Result<(), DdlError> {
    if name.is_empty()
        || !name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        return Err(err(
            "42601",
            format!(
                "invalid {label} name '{name}': only letters, digits, '-', and '_' are allowed"
            ),
        ));
    }
    Ok(())
}

#[cfg(test)]
#[path = "build_flags_tests.rs"]
mod tests;
