// SPDX-License-Identifier: BUSL-1.1

//! Document delete path: append a tombstone version and tombstone the row's
//! index entries at the same ordinal, so AS-OF reads still see the history.

use super::batch::DocumentEngine;
use crate::engine::document::store::StorageKey;

impl<'a> DocumentEngine<'a> {
    /// Delete `doc_id`. Returns `false` when the row had no live version.
    pub fn delete(&self, collection: &str, doc_id: &StorageKey) -> crate::Result<bool> {
        let Some(body) = self.sparse.versioned_get_current(
            self.database_id,
            self.tenant_id,
            collection,
            doc_id,
        )?
        else {
            return Ok(false);
        };
        let old_values = self.index_values(collection, &body)?;
        let sys_from = self.next_row_ordinal(collection, doc_id)?;
        let txn = self.sparse.begin_write()?;
        self.sparse.versioned_tombstone_in_txn(
            &txn,
            self.database_id,
            self.tenant_id,
            collection,
            doc_id,
            sys_from,
        )?;
        for (field, value) in &old_values {
            self.sparse.versioned_index_tombstone_in_txn(
                &txn,
                self.entry(collection, field, value, doc_id, sys_from),
            )?;
        }
        txn.commit().map_err(|e| crate::Error::Storage {
            engine: "sparse".into(),
            detail: format!("commit document delete: {e}"),
        })?;
        Ok(true)
    }
}

#[cfg(test)]
#[path = "delete_tests.rs"]
mod tests;
