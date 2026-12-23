// SPDX-License-Identifier: BUSL-1.1

//! Install of a restored spatial SRID (`crate::wal::SpatialSridRedo`), and
//! the check its RESTORE resolve makes against the destination index.

use nodedb_types::geometry::Srid;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::spatial_refine::mixed_srid_error;
use crate::engine::spatial::{RTree, SridMismatch, TreeSrid};
use crate::types::{DatabaseId, TenantId};
use crate::wal::SpatialSridRedo;

impl CoreLoop {
    /// Refuse the restored SRID `redo` when its destination index has another
    /// SRID fixed: `Error::MixedSrid`, so the RESTORE answers SQLSTATE 22000.
    pub(in crate::data::executor) fn check_restored_spatial_srid(
        &self,
        database_id: DatabaseId,
        tid: u64,
        redo: &SpatialSridRedo,
    ) -> crate::Result<()> {
        let entry = Srid::new(redo.srid).map_err(|e| crate::Error::Internal {
            detail: format!(
                "restore: the SRID of '{}.{}' in the backup: {e}",
                redo.collection, redo.field
            ),
        })?;
        let key = (
            database_id,
            TenantId::new(tid),
            redo.collection.clone(),
            redo.field.clone(),
        );
        match self.spatial_indexes.get(&key) {
            Some(rtree) if !rtree.accepts_srid(entry) => Err(mixed_srid_error(
                &redo.collection,
                &redo.field,
                SridMismatch {
                    index: rtree.srid(),
                    entry,
                },
            )),
            _ => Ok(()),
        }
    }

    /// Apply the restored spatial SRID `redo` of the record at `record_lsn`:
    /// the destination index takes it and keeps it. Returns whether it
    /// applied.
    pub(in crate::data::executor) fn replay_spatial_srid(
        &mut self,
        database_id: DatabaseId,
        tenant_id: u64,
        record_lsn: u64,
        redo: SpatialSridRedo,
        tombstones: &nodedb_wal::TombstoneSet,
    ) -> bool {
        if tombstones.is_tombstoned(
            database_id.as_u64(),
            tenant_id,
            &redo.collection,
            record_lsn,
        ) {
            return false;
        }
        let crs = self.crs_context();
        let resolved = Srid::new(redo.srid)
            .map_err(|e| e.to_string())
            .and_then(|srid| TreeSrid::resolve(srid, &crs).map_err(|e| e.to_string()));
        let tree_srid = match resolved {
            Ok(tree_srid) => tree_srid,
            Err(detail) => {
                self.replay_record_unapplied(
                    "spatial",
                    "restored_srid",
                    record_lsn,
                    &format!(
                        "SRID {} of '{}.{}': {detail}",
                        redo.srid, redo.collection, redo.field
                    ),
                );
                return false;
            }
        };
        // A restart replays the record over the index the boot load read
        // back, which a later DDL and write can have given another SRID. The
        // index keeps its own. A committed-redo apply refuses the difference.
        if self.applying_committed_redo()
            && let Err(e) = self.check_restored_spatial_srid(database_id, tenant_id, &redo)
        {
            self.replay_record_unapplied("spatial", "restored_srid", record_lsn, &e.to_string());
            return false;
        }
        if self.claim_for_validation() {
            return false;
        }
        if self.recording_redo_undo() {
            let fix =
                self.spatial_srid_fix_undo(database_id, tenant_id, &redo.collection, &redo.field);
            if !self.record_redo_capture(Ok(fix)) {
                return false;
            }
        }
        let tenant = TenantId::new(tenant_id);
        let memory = nodedb_mem::ScopedMemory::new(
            self.governor.clone(),
            database_id,
            tenant,
            nodedb_mem::EngineId::Spatial,
        );
        let rtree = self
            .spatial_indexes
            .entry((database_id, tenant, redo.collection, redo.field))
            .or_insert_with(|| RTree::new(memory, tree_srid));
        // Only a restart reaches a refused bind, and keeps the index's SRID.
        if rtree.bind_srid(tree_srid).is_ok() {
            rtree.fix_srid();
        }
        true
    }
}

#[cfg(test)]
#[path = "spatial_srid_install_tests.rs"]
mod tests;
