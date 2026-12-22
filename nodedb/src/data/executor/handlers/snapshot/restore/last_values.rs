// SPDX-License-Identifier: BUSL-1.1

//! The last-value cache rebuild that follows a tenant snapshot install.

use nodedb_physical::physical_plan::SnapshotClearTarget;

use crate::bridge::envelope::ErrorCode;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;

impl CoreLoop {
    /// Rebuild every enabled last-value cache of every installed scope.
    ///
    /// The install replaced the rows those caches were built from. A merged
    /// Raft snapshot dispatches with the default database and tenant 0 while
    /// each timeseries entry names its own database and tenant.
    pub(super) fn rebuild_installed_last_value_caches(
        &mut self,
        task: &ExecutionTask,
        tenant_id: u64,
        snap: &crate::types::TenantDataSnapshot,
        collections_to_clear: &[SnapshotClearTarget],
    ) -> Result<(), ErrorCode> {
        let mut scopes = std::collections::BTreeSet::new();
        scopes.insert((
            task.request.database_id,
            crate::types::TenantId::new(tenant_id),
        ));
        for target in collections_to_clear {
            scopes.insert((
                nodedb_types::DatabaseId::new(target.database_id),
                crate::types::TenantId::new(target.tenant_id),
            ));
        }
        for key in snap
            .ts_series_catalogs
            .iter()
            .map(|(k, _)| k)
            .chain(snap.timeseries.iter().map(|(k, _)| k))
            .chain(snap.flushed_ts_segments.iter().map(|b| &b.collection_key))
        {
            let (db_id, tid, _) = super::keys::parse_scoped_snapshot_key(key)?;
            scopes.insert((
                nodedb_types::DatabaseId::new(db_id),
                crate::types::TenantId::new(tid),
            ));
        }
        for (db_id, tid) in scopes {
            self.rebuild_last_value_caches_of(db_id, tid)
                .map_err(|e| ErrorCode::Internal {
                    detail: format!("restore: last-value cache rebuild failed: {e}"),
                })?;
        }
        Ok(())
    }
}
