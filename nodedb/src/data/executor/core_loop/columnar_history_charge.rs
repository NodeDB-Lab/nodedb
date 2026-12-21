// SPDX-License-Identifier: BUSL-1.1

//! The memory charge of plain columnar row-version history.
//!
//! Every plain columnar and spatial collection keeps row-version stamps and
//! per-key chains beside its segments (`MutationEngine::version_memory_bytes`).
//! Those bytes are charged to the governor's columnar budget under the
//! collection's database and tenant. The charge follows the bytes: every
//! columnar write, every committed redo that wrote a columnar collection,
//! boot replay, and every history purge recharge it. A collection that left
//! the core releases its charge.

use nodedb_mem::EngineId;
use nodedb_physical::physical_plan::ColumnarOp;

use crate::data::executor::task::ExecutionTask;
use crate::types::{DatabaseId, TenantId};

/// One columnar collection on a core.
pub(in crate::data::executor) type ColumnarKey = (DatabaseId, TenantId, String);

impl super::CoreLoop {
    /// Bring the history charge of the collection a dispatched columnar
    /// write `op` names in line with its versions. A read changes nothing.
    pub(in crate::data::executor) fn recharge_columnar_written(
        &mut self,
        task: &ExecutionTask,
        op: &ColumnarOp,
    ) {
        let written = match op {
            ColumnarOp::Insert { collection, .. }
            | ColumnarOp::Update { collection, .. }
            | ColumnarOp::Delete { collection, .. }
            | ColumnarOp::ResolvedUpdate { collection, .. }
            | ColumnarOp::ResolvedDelete { collection, .. }
            | ColumnarOp::ResolveDml { collection, .. }
            | ColumnarOp::Truncate { collection, .. } => Some(collection),
            ColumnarOp::Scan { .. } | ColumnarOp::MaterializeScan { .. } => None,
        };
        if let Some(collection) = written {
            self.recharge_columnar_history(&(
                task.request.database_id,
                task.request.tenant_id,
                collection.as_str().to_string(),
            ));
        }
    }

    /// Bring `key`'s history charge in line with its stored versions. A
    /// collection no engine holds releases its charge.
    pub(in crate::data::executor) fn recharge_columnar_history(&mut self, key: &ColumnarKey) {
        let bytes = self
            .columnar_engines
            .get(key)
            .map_or(0, |engine| engine.version_memory_bytes());
        let charges = &mut self.maintenance.version_purge.columnar_history;
        if charges
            .get(key)
            .is_some_and(|(charged, _)| *charged == bytes)
        {
            return;
        }
        // Release the prior charge first, so a recharge never counts the
        // history twice.
        charges.remove(key);
        if bytes == 0 {
            return;
        }
        let token = self
            .governor
            .charge(key.0, key.1, EngineId::Columnar, bytes);
        self.maintenance
            .version_purge
            .columnar_history
            .insert(key.clone(), (bytes, token));
    }

    /// Recharge every columnar collection on this core, and release the
    /// charge of every collection that left it. Boot runs it once replay
    /// ends.
    pub(in crate::data) fn recharge_all_columnar_history(&mut self) {
        let mut keys: Vec<ColumnarKey> = self.columnar_engines.keys().cloned().collect();
        keys.extend(
            self.maintenance
                .version_purge
                .columnar_history
                .keys()
                .filter(|key| !self.columnar_engines.contains_key(*key))
                .cloned()
                .collect::<Vec<_>>(),
        );
        for key in keys {
            self.recharge_columnar_history(&key);
        }
    }
}

#[cfg(test)]
#[path = "columnar_history_charge_tests.rs"]
mod tests;
