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
mod tests {
    //! Collection name validation tests.

    use super::{resolve_crdt_flag, validate_crdt_signing_storage};

    fn opts(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn crdt_true_on_document_collection_resolves_true() {
        let options = opts(&[("crdt", "true")]);
        let flag = resolve_crdt_flag(&options, &nodedb_types::CollectionType::document())
            .expect("crdt=true on a document collection must resolve");
        assert!(flag);
    }

    #[test]
    fn crdt_true_on_non_document_collection_rejected() {
        let options = opts(&[("crdt", "true")]);
        let err = resolve_crdt_flag(&options, &nodedb_types::CollectionType::columnar())
            .expect_err("crdt=true on a non-document collection must be rejected");
        assert_eq!(err.sqlstate, "42601");
    }

    #[test]
    fn crdt_garbage_value_rejected() {
        let options = opts(&[("crdt", "maybe")]);
        let err = resolve_crdt_flag(&options, &nodedb_types::CollectionType::document())
            .expect_err("a non-boolean crdt value must be rejected");
        assert_eq!(err.sqlstate, "42601");
    }

    #[test]
    fn signed_deltas_require_crdt_and_authenticated_wal() {
        let no_crdt = validate_crdt_signing_storage(true, false, true)
            .expect_err("signed deltas without CRDT must be rejected");
        assert_eq!(no_crdt.sqlstate, "42601");

        let unauthenticated_wal = validate_crdt_signing_storage(true, true, false)
            .expect_err("signed deltas without authenticated WAL must be rejected");
        assert_eq!(unauthenticated_wal.sqlstate, "55000");

        validate_crdt_signing_storage(true, true, true)
            .expect("signed CRDT deltas with authenticated WAL must be accepted");
        validate_crdt_signing_storage(false, false, false)
            .expect("ordinary collections do not require WAL encryption");
    }

    #[test]
    fn balanced_on_crdt_collection_rejected_with_0a000() {
        let err = super::validate_balanced_storage(true, true)
            .expect_err("BALANCED ON with crdt=true must be rejected");
        assert_eq!(err.sqlstate, "0A000");

        super::validate_balanced_storage(false, true)
            .expect("BALANCED ON without crdt must be accepted");
        super::validate_balanced_storage(true, false)
            .expect("crdt=true without BALANCED ON must be accepted");
    }

    #[test]
    fn crdt_absent_defaults_false() {
        let options = opts(&[("engine", "kv")]);
        let flag = resolve_crdt_flag(&options, &nodedb_types::CollectionType::document())
            .expect("absent crdt option must resolve to a default");
        assert!(!flag);
    }

    /// Collection name validation: allowed chars are `[a-zA-Z0-9_-]`.
    fn validate_name(name: &str) -> bool {
        !name.is_empty()
            && name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    }

    #[test]
    fn valid_collection_names() {
        assert!(validate_name("docs"));
        assert!(validate_name("my_collection"));
        assert!(validate_name("my-collection"));
        assert!(validate_name("Collection123"));
        assert!(validate_name("a"));
    }

    #[test]
    fn invalid_collection_names_rejected() {
        // Semicolons are sent by psql in multi-statement queries —
        // must be rejected with a clear error, not stored silently.
        assert!(!validate_name("docs;"));
        assert!(!validate_name("bad;name"));
        assert!(!validate_name("bad name"));
        assert!(!validate_name("bad.name"));
        assert!(!validate_name("bad/name"));
        assert!(!validate_name(""));
        assert!(!validate_name("events;"));
        assert!(!validate_name("orders;"));
    }

    #[test]
    fn dropped_collection_replace_requires_owner_or_admin() {
        use std::sync::Arc;

        use crate::bridge::dispatch::Dispatcher;
        use crate::control::security::catalog::StoredCollection;
        use crate::control::security::identity::{
            AuthMethod, AuthenticatedIdentity, DatabaseSet, Role,
        };
        use crate::control::state::SharedState;
        use crate::types::{DatabaseId, TenantId};
        use crate::wal::WalManager;

        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("dropped-replace.wal")).expect("wal"),
        );
        let (dispatcher, _sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("state");

        let tenant = TenantId::new(1);
        let mut existing = StoredCollection::new(1, "dropped_docs", "alice");
        existing.is_active = false;
        let db_set = DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]);

        let owner = AuthenticatedIdentity::new_regular(
            10,
            "alice",
            tenant,
            AuthMethod::Trust,
            vec![Role::ReadWrite],
            None,
            db_set.clone(),
        );
        let stranger = AuthenticatedIdentity::new_regular(
            11,
            "bob",
            tenant,
            AuthMethod::Trust,
            vec![Role::ReadWrite],
            None,
            db_set.clone(),
        );
        let admin = AuthenticatedIdentity::new_regular(
            12,
            "ta",
            tenant,
            AuthMethod::Trust,
            vec![Role::TenantAdmin],
            None,
            db_set,
        );

        assert!(
            super::authorize_dropped_collection_replace(
                &state,
                &owner,
                DatabaseId::DEFAULT,
                &existing,
                "collection",
            )
            .is_ok()
        );
        let err = super::authorize_dropped_collection_replace(
            &state,
            &stranger,
            DatabaseId::DEFAULT,
            &existing,
            "collection",
        )
        .expect_err("non-owner must be refused before purge");
        assert_eq!(err.sqlstate, "42501");
        assert!(
            super::authorize_dropped_collection_replace(
                &state,
                &admin,
                DatabaseId::DEFAULT,
                &existing,
                "collection",
            )
            .is_ok()
        );
    }
}
