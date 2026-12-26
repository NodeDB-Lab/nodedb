// SPDX-License-Identifier: BUSL-1.1

//! Shared helpers for the protocol-neutral constraint DDL handlers.

use crate::control::security::catalog::StoredCollection;
use crate::control::server::shared::ddl::neutral::rewrite_propose::rewrite_collection;
use crate::control::server::shared::ddl::result::DdlError;
use crate::control::state::SharedState;

/// Build a [`DdlError`] from an ANSI SQLSTATE code and message.
pub(super) fn err(code: &str, msg: &str) -> DdlError {
    DdlError::new(code, msg)
}

/// Apply `edit` to the constraints of the collection `seen` names, register
/// the new shape on this node's Data Plane, and bump the schema version.
///
/// State and transition constraints are enforced on the Data Plane. A
/// proposal buffered in an open transaction runs no post-apply, so this call
/// registers the new shape for the transaction's later statements.
pub(super) async fn persist_constraints(
    state: &SharedState,
    seen: &StoredCollection,
    edit: impl FnOnce(&mut StoredCollection) -> Result<(), DdlError> + Send,
) -> Result<(), DdlError> {
    let (outcome, planned) =
        rewrite_collection(state, seen, |row| edit(row).map(|()| Vec::new())).await?;
    super::super::collection::register_proposed_collection(state, outcome, &planned)
        .await
        .map_err(|e| DdlError::from_error(&e))?;
    state.schema_version.bump();
    Ok(())
}
