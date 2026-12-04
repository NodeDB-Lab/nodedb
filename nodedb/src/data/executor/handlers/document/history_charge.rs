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
mod tests {
    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
    use nodedb_types::{StorageKey, Surrogate};

    use super::*;
    use crate::data::executor::core_loop::tests::make_core_with_dir;
    use crate::engine::document::store::CollectionConfig;

    fn register_mode(
        core: &mut CoreLoop,
        db: DatabaseId,
        tid: TenantId,
        coll: &str,
        mode: StorageMode,
    ) {
        let cfg = CollectionConfig::new(coll).with_storage_mode(mode);
        core.doc_configs.insert((db, tid, coll.to_string()), cfg);
    }

    #[test]
    fn a_restart_recharges_the_stored_history() {
        let dir = tempfile::tempdir().expect("tempdir");
        {
            let (core, _tx, _rx) = make_core_with_dir(dir.path());
            let key = StorageKey::for_surrogate(Surrogate::new(1));
            core.sparse
                .put(0, 4, "docs", &key, b"v1", 100)
                .expect("put");
            core.sparse
                .put(0, 4, "docs", &key, b"v2", 200)
                .expect("put");
        }
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let slot = (
            EngineId::DocumentSchemaless,
            DatabaseId::new(0),
            TenantId::new(4),
        );
        assert!(!core.document_history_mem.contains_key(&slot));

        core.recharge_all_document_history().expect("recharge");

        let stored = core.sparse.document_history_bytes(0, 4).expect("counter");
        assert!(stored > 0);
        assert_eq!(
            core.document_history_mem.get(&slot).map(|t| t.size()),
            Some(usize::try_from(stored).expect("fits"))
        );
        assert!(!core.document_history_mem.contains_key(&(
            EngineId::DocumentStrict,
            DatabaseId::new(0),
            TenantId::new(4),
        )));
    }

    #[test]
    fn strict_and_schemaless_history_charge_separate_engine_budgets() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let db = DatabaseId::DEFAULT;
        let tid = TenantId::new(9);
        let schema =
            StrictSchema::new(vec![ColumnDef::required("id", ColumnType::String)]).unwrap();
        register_mode(
            &mut core,
            db,
            tid,
            "strict_t",
            StorageMode::Strict { schema },
        );
        register_mode(&mut core, db, tid, "loose_t", StorageMode::Schemaless);

        let k = StorageKey::for_surrogate(Surrogate::new(1));
        core.sparse
            .put(0, 9, "strict_t", &k, b"old_strict", 100)
            .unwrap();
        core.sparse
            .put(0, 9, "strict_t", &k, b"new_strict", 200)
            .unwrap();
        core.sparse
            .put(0, 9, "loose_t", &k, b"old_loose_long_body", 100)
            .unwrap();
        core.sparse.put(0, 9, "loose_t", &k, b"new", 200).unwrap();

        core.recharge_document_history(db, tid).unwrap();

        let strict_charge = core
            .document_history_mem
            .get(&(EngineId::DocumentStrict, db, tid))
            .map(|t| t.size())
            .unwrap_or(0);
        let loose_charge = core
            .document_history_mem
            .get(&(EngineId::DocumentSchemaless, db, tid))
            .map(|t| t.size())
            .unwrap_or(0);
        assert!(strict_charge > 0);
        assert!(loose_charge > strict_charge);
        assert_eq!(
            (strict_charge + loose_charge) as u64,
            core.sparse.document_history_bytes(0, 9).unwrap()
        );
    }
}
