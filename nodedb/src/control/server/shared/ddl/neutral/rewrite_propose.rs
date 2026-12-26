// SPDX-License-Identifier: BUSL-1.1

//! Rewrites of one catalog record.
//!
//! A statement that edits a record proposes the whole record. The edit runs on
//! the row read under the preparation lock and lease that span the apply, so
//! two statements on one record both keep their change. Inside a transaction
//! the row is the one the transaction sees, and COMMIT refuses the block when
//! the committed row changed since.

use crate::control::catalog_entry::CatalogEntry;
use crate::control::metadata_proposer::{BatchOutcome, propose_catalog_batch_async};
use crate::control::propose_outcome::ProposeOutcome;
use crate::control::security::catalog::{StoredCollection, SystemCatalog};
use crate::control::server::shared::ddl::result::DdlError;
use crate::control::state::SharedState;

/// Rewrite the record `read` returns.
///
/// `edit` gets the current record and returns the other rows the change needs.
/// Its refusals run against that record. `gone` answers when there is none.
/// Returns the record proposed.
pub(crate) async fn propose_rewrite<R: Clone + Send>(
    state: &SharedState,
    read: impl FnOnce(&SystemCatalog) -> crate::Result<Option<R>> + Send,
    gone: DdlError,
    edit: impl FnOnce(&mut R) -> Result<Vec<CatalogEntry>, DdlError> + Send,
    entry: impl FnOnce(R) -> CatalogEntry + Send,
) -> Result<(ProposeOutcome, R), DdlError> {
    let mut planned = None;
    let mut refused = None;
    let batch = propose_catalog_batch_async(state, |catalog| {
        let Some(mut row) = read(catalog)? else {
            refused = Some(gone);
            return Ok(Vec::new());
        };
        match edit(&mut row) {
            Ok(companions) => {
                planned = Some(row.clone());
                let mut entries = vec![entry(row)];
                entries.extend(companions);
                Ok(entries)
            }
            Err(error) => {
                refused = Some(error);
                Ok(Vec::new())
            }
        }
    })
    .await
    .map_err(|e| DdlError::from_error_in_context("metadata propose", &e))?;

    if let Some(error) = refused {
        return Err(error);
    }
    let outcome = match batch.outcome {
        BatchOutcome::Replicated { log_index } => ProposeOutcome::Replicated { log_index },
        BatchOutcome::Buffered => ProposeOutcome::Buffered,
        BatchOutcome::Empty => return Err(DdlError::internal("proposed an empty catalog batch")),
    };
    let planned = planned.ok_or_else(|| DdlError::internal("rewrite planned no row"))?;
    Ok((outcome, planned))
}

/// [`propose_rewrite`] for the collection record `seen` names. A collection
/// dropped or recreated since `seen` was read is refused. The caller checked
/// its rights against the owner in `seen`, so a new owner refuses the
/// statement with `40001`, and a retry checks again.
pub(crate) async fn rewrite_collection(
    state: &SharedState,
    seen: &StoredCollection,
    edit: impl FnOnce(&mut StoredCollection) -> Result<Vec<CatalogEntry>, DdlError> + Send,
) -> Result<(ProposeOutcome, StoredCollection), DdlError> {
    rewrite_incarnation(state, seen, |row| {
        refuse_new_owner(row, seen)?;
        edit(row)
    })
    .await
}

/// [`rewrite_collection`] whoever owns the collection by now, for a statement
/// that already changed the collection's rows and must finish its record.
pub(crate) async fn rewrite_incarnation(
    state: &SharedState,
    seen: &StoredCollection,
    edit: impl FnOnce(&mut StoredCollection) -> Result<Vec<CatalogEntry>, DdlError> + Send,
) -> Result<(ProposeOutcome, StoredCollection), DdlError> {
    propose_rewrite(
        state,
        |catalog| {
            Ok(catalog
                .get_collection(seen.database_id, seen.tenant_id, &seen.name)?
                .filter(|row| {
                    row.incarnation == seen.incarnation && row.is_active == seen.is_active
                }))
        },
        DdlError::new(
            "42P01",
            format!("collection '{}' does not exist", seen.name),
        ),
        edit,
        |row| CatalogEntry::PutCollection(Box::new(row)),
    )
    .await
}

/// Refuse a statement planned for the owner in `seen` when `row` has another.
pub(crate) fn refuse_new_owner(
    row: &StoredCollection,
    seen: &StoredCollection,
) -> Result<(), DdlError> {
    if row.owner == seen.owner {
        return Ok(());
    }
    Err(DdlError::new(
        "40001",
        format!(
            "the owner of collection '{}' changed during the statement; retry it",
            seen.name
        ),
    ))
}
