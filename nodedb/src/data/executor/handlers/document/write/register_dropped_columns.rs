// SPDX-License-Identifier: BUSL-1.1

//! What a `Register` frees for the columns `ALTER ... DROP COLUMN` removed
//! from a strict collection.

use nodedb_physical::physical_plan::StorageMode;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::reclaim::spatial::reclaim_spatial_field_checkpoint;
use crate::data::executor::handlers::reclaim_retry::retry_reclaim;
use crate::types::{DatabaseId, TenantId};

impl CoreLoop {
    /// Free the SRID of every dropped geometry column of collection `key`:
    /// the column's R-tree, its reverse-map records and this core's checkpoint
    /// files for it. A name a current column holds is left alone.
    ///
    /// `Err` when a checkpoint file stays: the index stays too, so the next
    /// register tries again.
    pub(super) fn free_dropped_spatial_columns(
        &mut self,
        key: &(DatabaseId, TenantId, String),
    ) -> crate::Result<()> {
        let Some(StorageMode::Strict { schema }) =
            self.doc_configs.get(key).map(|config| &config.storage_mode)
        else {
            return Ok(());
        };
        let dropped: Vec<String> = schema
            .dropped_columns
            .iter()
            .map(|dropped| dropped.def.name.clone())
            .filter(|name| !schema.columns.iter().any(|column| column.name == *name))
            .collect();
        let (db, tid, collection) = key;
        for field in dropped {
            let index_key = (*db, *tid, collection.clone(), field);
            if !self.spatial_indexes.contains_key(&index_key) {
                continue;
            }
            retry_reclaim(
                "spatial column checkpoint",
                tid.as_u64(),
                collection,
                || reclaim_spatial_field_checkpoint(&self.data_dir, self.core_id, &index_key),
            )?;
            self.spatial_indexes.remove(&index_key);
            self.spatial_doc_map.retain(|(d, t, c, f, _), _| {
                !(d == db && t == tid && c == collection && *f == index_key.3)
            });
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "register_dropped_columns_tests.rs"]
mod tests;
