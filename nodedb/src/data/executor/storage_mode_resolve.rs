// SPDX-License-Identifier: BUSL-1.1

//! The storage mode a core's `doc_configs` holds for a collection.
//!
//! A conversion reaches a replica through two logs. The data-group entry
//! rewrites the rows, and the metadata entry changes the catalog row. Either
//! can apply first on a replica, so the catalog row alone does not name the
//! encoding of the rows on this core. The core's conversion record and the
//! catalog row's conversion stamp decide it together.

use nodedb_physical::physical_plan::{StorageConversion, StorageMode};
use nodedb_types::Hlc;

use crate::data::executor::core_loop::CoreLoop;
use crate::engine::sparse::btree::storage_conversion::StorageConversionRecord;
use crate::types::DatabaseId;

/// The mode the rows hold, from the catalog row's `declared` mode and `stamp`
/// and this core's conversion `record`. A record or stamp of another
/// incarnation describes rows that are gone, so it counts as absent.
///
/// - The record is ahead: the rows converted, and the catalog row follows.
/// - The two agree: the catalog row names the rows, with any later ALTER.
/// - The stamp is ahead: this replica's log has not reached the conversion.
fn resolved_mode(
    declared: &StorageMode,
    stamp: Option<&StorageConversion>,
    incarnation: Hlc,
    record: Option<&StorageConversionRecord>,
) -> StorageMode {
    let record = record.filter(|record| record.incarnation == incarnation);
    let stamp = stamp.filter(|stamp| stamp.incarnation == incarnation);
    let applied = record.map_or(0, |record| record.generation);
    let cataloged = stamp.map_or(0, |stamp| stamp.generation);
    match (record, stamp) {
        (Some(record), _) if applied > cataloged => record.target.clone(),
        (_, Some(stamp)) if cataloged > applied => stamp.source.clone(),
        _ => declared.clone(),
    }
}

impl CoreLoop {
    /// The mode this core holds `collection`'s rows in. Only the home core
    /// stores the rows. Any other core takes the catalog row's mode.
    pub(in crate::data::executor) fn resolve_storage_mode(
        &self,
        database_id: DatabaseId,
        tenant_id: u64,
        collection: &str,
        declared: &StorageMode,
        stamp: Option<&StorageConversion>,
        incarnation: Hlc,
    ) -> crate::Result<StorageMode> {
        if !self.owns_collection(database_id, collection)? {
            return Ok(declared.clone());
        }
        let record =
            self.sparse
                .get_storage_conversion(database_id.as_u64(), tenant_id, collection)?;
        Ok(resolved_mode(declared, stamp, incarnation, record.as_ref()))
    }
}

#[cfg(test)]
#[path = "storage_mode_resolve_tests.rs"]
mod tests;
