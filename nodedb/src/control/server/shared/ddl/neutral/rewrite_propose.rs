// SPDX-License-Identifier: BUSL-1.1

//! Rewrites of one catalog record.
//!
//! A statement that edits a record proposes the whole record. The edit runs on
//! the row read under the preparation lock and lease that span the apply, so
//! two statements on one record both keep their change. Inside a transaction
//! the row is the one the transaction sees, and COMMIT refuses the block when
//! the committed row changed since.

use crate::control::catalog_entry::CatalogEntry;
use crate::control::catalog_entry::collection_limits::check_collection_limits;
use crate::control::metadata_proposer::{
    BatchOutcome, ProposeOutcome, propose_catalog_batch_async,
};
use crate::control::security::catalog::StoredCollection;
use crate::control::server::shared::ddl::result::DdlError;
use crate::control::state::SharedState;

/// Rewrite the collection record `seen` names.
///
/// `edit` gets the current row and returns the other rows the change needs.
/// Its refusals run against that row. A collection dropped or recreated since
/// `seen` was read is refused. Returns the row proposed.
pub(crate) async fn rewrite_collection(
    state: &SharedState,
    seen: &StoredCollection,
    edit: impl FnOnce(&mut StoredCollection) -> Result<Vec<CatalogEntry>, DdlError> + Send,
) -> Result<(ProposeOutcome, StoredCollection), DdlError> {
    let mut planned = None;
    let mut refused = None;
    let batch = propose_catalog_batch_async(state, |catalog| {
        let current = catalog
            .get_collection(seen.database_id, seen.tenant_id, &seen.name)?
            .filter(|row| row.incarnation == seen.incarnation && row.is_active == seen.is_active);
        let Some(mut row) = current else {
            refused = Some(DdlError::new(
                "42P01",
                format!("collection '{}' does not exist", seen.name),
            ));
            return Ok(Vec::new());
        };
        let companions = match edit(&mut row) {
            Ok(companions) => companions,
            Err(error) => {
                refused = Some(error);
                return Ok(Vec::new());
            }
        };
        let entry = CatalogEntry::PutCollection(Box::new(row.clone()));
        check_collection_limits(&entry)?;
        planned = Some(row);
        let mut entries = vec![entry];
        entries.extend(companions);
        Ok(entries)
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
