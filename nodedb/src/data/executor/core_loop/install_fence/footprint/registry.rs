// SPDX-License-Identifier: BUSL-1.1

//! The core state a footprint reads to name what an op touches beyond its
//! plan.
//!
//! A sorted-index op names only its index, an aggregate op only its
//! aggregate, a CRDT apply only its collection, and an overlay drop only
//! its transaction. The core's registries name the rest. A footprint is
//! computed only while a fence is armed, so these lookups cost nothing
//! otherwise.

use nodedb_crdt::constraint::ConstraintKind;

use crate::data::executor::core_loop::CoreLoop;
use crate::types::{DatabaseId, TenantId, TxnId};

/// What a footprint asks the core.
pub(in crate::data::executor) trait FenceRegistry {
    /// The stored name of the collection the sorted index `index` of `db`
    /// and `tenant` covers. `None` when no such index is registered.
    fn sorted_index_collection(
        &self,
        db: DatabaseId,
        tenant: TenantId,
        index: &str,
    ) -> Option<String>;

    /// The stored name of the root collection of the registered aggregate
    /// `name`. `None` when it is not registered or its chain loops.
    fn aggregate_root(&self, db: DatabaseId, tenant: TenantId, name: &str) -> Option<String>;

    /// The stored name of the root collection a chain reading `source`
    /// reads. `None` when the chain loops.
    fn aggregate_source_root(
        &self,
        db: DatabaseId,
        tenant: TenantId,
        source: &str,
    ) -> Option<String>;

    /// The stored names of the collections the foreign-key constraints of
    /// the stored name `collection` read. A tenant with no CRDT state holds
    /// no constraint.
    fn crdt_referents(&self, db: DatabaseId, tenant: TenantId, collection: &str) -> Vec<String>;

    /// The collections whose state the drop of transaction `txn`'s overlay
    /// changes: the columnar engines it created and the timeseries
    /// collections it holds a resolve on.
    fn overlay_collections(&self, txn: TxnId) -> Vec<(DatabaseId, String)>;
}

impl FenceRegistry for CoreLoop {
    fn sorted_index_collection(
        &self,
        db: DatabaseId,
        tenant: TenantId,
        index: &str,
    ) -> Option<String> {
        self.kv_engine
            .sorted_index_def(db.as_u64(), tenant.as_u64(), index)
            .map(|def| def.collection.clone())
    }

    fn aggregate_root(&self, db: DatabaseId, tenant: TenantId, name: &str) -> Option<String> {
        self.continuous_agg_mgr
            .root_of(db.as_u64(), tenant.as_u64(), name)
    }

    fn aggregate_source_root(
        &self,
        db: DatabaseId,
        tenant: TenantId,
        source: &str,
    ) -> Option<String> {
        self.continuous_agg_mgr
            .root_of_source(db.as_u64(), tenant.as_u64(), source)
    }

    fn crdt_referents(&self, db: DatabaseId, tenant: TenantId, collection: &str) -> Vec<String> {
        let Some(engine) = self.crdt_engines.get(&(db, tenant)) else {
            return Vec::new();
        };
        let mut referents: Vec<String> = engine
            .validator
            .constraints_for(collection)
            .into_iter()
            .filter_map(|constraint| match &constraint.kind {
                ConstraintKind::ForeignKey { ref_collection, .. }
                | ConstraintKind::BiTemporalFK { ref_collection, .. } => {
                    Some(ref_collection.clone())
                }
                ConstraintKind::Unique
                | ConstraintKind::NotNull
                | ConstraintKind::NotNullIfPresent
                | ConstraintKind::Check { .. } => None,
            })
            .collect();
        referents.sort();
        referents.dedup();
        referents
    }

    fn overlay_collections(&self, txn: TxnId) -> Vec<(DatabaseId, String)> {
        let created = self
            .txn_created_columnar_engines
            .get(&txn)
            .into_iter()
            .flat_map(|map| map.keys())
            .map(|(db, _, collection)| (*db, collection.clone()));
        let held = self
            .ts_resolve_holds
            .iter()
            .filter(|(_, holders)| holders.contains(&txn))
            .map(|((db, _, collection), _)| (*db, collection.clone()));
        let mut collections: Vec<(DatabaseId, String)> = created.chain(held).collect();
        collections.sort();
        collections.dedup();
        collections
    }
}

#[cfg(test)]
#[path = "registry_tests.rs"]
pub(in crate::data::executor::core_loop::install_fence) mod tests;
