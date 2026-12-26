// SPDX-License-Identifier: BUSL-1.1

//! Mode-aware charging of reclaimable document history to document engine memory budgets.
//!
//! Every collection's reclaimable history (superseded versions, tombstones,
//! versioned index history) is keyed per `(database_id, tenant, collection)` in
//! `DOCUMENT_HISTORY_BYTES`. Recharging inspects each collection's registered
//! `StorageMode` in `doc_configs`: `Strict` charges `EngineId::DocumentStrict`,
//! everything else (including legacy `{db}:{tenant}` entries) charges
//! `EngineId::DocumentSchemaless`.

use std::collections::BTreeSet;

use nodedb_mem::{EngineId, ScopedMemory};
use nodedb_physical::physical_plan::StorageMode;

use crate::data::executor::core_loop::CoreLoop;
use crate::types::{DatabaseId, TenantId};

impl CoreLoop {
    /// Target document memory engine for one collection's history.
    pub(in crate::data::executor) fn document_engine_for(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
    ) -> EngineId {
        match self.doc_config(database_id, tid, collection) {
            Some(cfg) if matches!(cfg.storage_mode, StorageMode::Strict { .. }) => {
                EngineId::DocumentStrict
            }
            _ => EngineId::DocumentSchemaless,
        }
    }

    /// Replace `(database_id, tenant_id)`'s document-history charges across
    /// `DocumentSchemaless` and `DocumentStrict` with current reclaimable bytes.
    pub(in crate::data::executor) fn recharge_document_history(
        &mut self,
        database_id: DatabaseId,
        tenant_id: TenantId,
    ) -> crate::Result<()> {
        crate::fail_point_err!("document_history::recharge", |detail| {
            crate::Error::Internal { detail }
        });
        let entries = self
            .sparse
            .document_history_entries_for_tenant(database_id.as_u64(), tenant_id.as_u64())?;
        let mut schemaless: u64 = 0;
        let mut strict: u64 = 0;
        for (coll, entry_bytes) in entries {
            let engine = match coll.as_deref() {
                Some(name) => {
                    self.document_engine_for(database_id.as_u64(), tenant_id.as_u64(), name)
                }
                None => EngineId::DocumentSchemaless,
            };
            match engine {
                EngineId::DocumentStrict => strict = strict.saturating_add(entry_bytes),
                _ => schemaless = schemaless.saturating_add(entry_bytes),
            }
        }
        self.set_document_history_charge(
            EngineId::DocumentSchemaless,
            database_id,
            tenant_id,
            usize::try_from(schemaless).unwrap_or(usize::MAX),
        );
        self.set_document_history_charge(
            EngineId::DocumentStrict,
            database_id,
            tenant_id,
            usize::try_from(strict).unwrap_or(usize::MAX),
        );
        Ok(())
    }

    fn set_document_history_charge(
        &mut self,
        engine: EngineId,
        database_id: DatabaseId,
        tenant_id: TenantId,
        bytes: usize,
    ) {
        let key = (engine, database_id, tenant_id);
        if self
            .document_history_mem
            .get(&key)
            .is_some_and(|token| token.size() == bytes)
        {
            return;
        }
        // Release prior charge first so reduced or zero footprint does not double-count.
        self.document_history_mem.remove(&key);
        if bytes == 0 {
            return;
        }
        let mem = ScopedMemory::new(self.governor.clone(), database_id, tenant_id, engine);
        self.document_history_mem.insert(key, mem.charge(bytes));
    }

    /// Recharge every tenant holding document history or an existing charge.
    pub(in crate::data) fn recharge_all_document_history(&mut self) -> crate::Result<()> {
        let mut pairs: BTreeSet<(u64, u64)> = self
            .sparse
            .document_history_tenants()?
            .into_iter()
            .collect();
        for &(_, db, tid) in self.document_history_mem.keys() {
            pairs.insert((db.as_u64(), tid.as_u64()));
        }
        for (database_id, tenant) in pairs {
            self.recharge_document_history(DatabaseId::new(database_id), TenantId::new(tenant))?;
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "history_charge_tests.rs"]
mod tests;
