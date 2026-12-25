// SPDX-License-Identifier: BUSL-1.1

//! Change one collection record from the row read under the preparation lock.

use crate::control::catalog_entry::CatalogEntry;
use crate::control::security::catalog::StoredCollection;
use crate::control::state::SharedState;

use super::catalog_batch::propose_catalog_batch_async;

/// Apply `edit` to the current record of the collection `seen` names, and
/// propose it. `edit` returns `false` to leave the record as it is.
///
/// A collection dropped or recreated since `seen` was read is left alone.
pub async fn update_collection(
    state: &SharedState,
    seen: &StoredCollection,
    edit: impl FnOnce(&mut StoredCollection) -> bool,
) -> crate::Result<()> {
    propose_catalog_batch_async(state, |catalog| {
        let current = catalog
            .get_collection(seen.database_id, seen.tenant_id, &seen.name)?
            .filter(|row| row.incarnation == seen.incarnation && row.is_active == seen.is_active);
        Ok(match current {
            Some(mut row) if edit(&mut row) => {
                vec![CatalogEntry::PutCollection(Box::new(row))]
            }
            _ => Vec::new(),
        })
    })
    .await?;
    Ok(())
}
