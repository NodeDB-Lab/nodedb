// SPDX-License-Identifier: BUSL-1.1

//! Permission-tree definition changes the metadata applier committed but the
//! permission cache has not taken yet.
//!
//! The applier runs synchronously and cannot take the cache's async lock, so
//! it queues each change here. The planning view and the lease coverage
//! apply the queue before they read the cache. Changes apply in commit
//! order.

use std::sync::Mutex;

use crate::control::security::catalog::{StoredCollection, SystemCatalog};
use crate::control::security::permission_tree::{
    PermissionCache, PermissionTreeDef, SourceIndex, TreeKey,
};

/// One committed change to a collection's tree definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TreeDefChange {
    Register {
        key: TreeKey,
        def: PermissionTreeDef,
    },
    Unregister {
        key: TreeKey,
    },
}

impl TreeDefChange {
    /// The change a committed collection descriptor of any database makes.
    /// An inactive collection governs nothing.
    pub fn from_collection(stored: &StoredCollection) -> crate::Result<Self> {
        let key = TreeKey::new(stored.database_id, stored.tenant_id, stored.name.clone());
        let def = match (&stored.permission_tree_def, stored.is_active) {
            (Some(json), true) => json,
            _ => return Ok(Self::Unregister { key }),
        };
        let def: PermissionTreeDef =
            sonic_rs::from_str(def).map_err(|e| crate::Error::Serialization {
                format: "json".into(),
                detail: format!("PERMISSION_TREE of collection '{}': {e}", key.collection),
            })?;
        Ok(Self::Register { key, def })
    }

    /// Record this committed change in the source index, ahead of the cache.
    pub fn note_committed(&self, sources: &SourceIndex) {
        match self {
            Self::Register { key, def } => sources.note_committed(key, Some(def)),
            Self::Unregister { key } => sources.note_committed(key, None),
        }
    }

    /// Apply this change to `cache`.
    pub fn apply(self, cache: &mut PermissionCache) {
        match self {
            Self::Register { key, def } => cache.register_tree_def(key, def),
            Self::Unregister { key } => cache.unregister_tree_def(&key),
        }
    }
}

/// A cache holding the tree definition of every collection `catalog` stores,
/// in every database. Boot builds the cache with this; the edges and grants
/// load once the data groups replayed.
pub fn cache_from_catalog(catalog: &SystemCatalog) -> crate::Result<PermissionCache> {
    let mut cache = PermissionCache::new();
    load_tree_defs(&mut cache, catalog)?;
    Ok(cache)
}

/// Apply the tree definition of every collection `catalog` stores, in every
/// database, to `cache` in place. The cache keeps its source index, so an
/// authorization fence built on that index sees every definition loaded.
pub fn load_tree_defs(cache: &mut PermissionCache, catalog: &SystemCatalog) -> crate::Result<()> {
    for stored in &catalog.load_all_collections_across_databases()? {
        TreeDefChange::from_collection(stored)?.apply(cache);
    }
    Ok(())
}

/// The queue of committed changes not yet in the cache.
#[derive(Debug, Default)]
pub struct PendingTreeDefs {
    changes: Mutex<Vec<TreeDefChange>>,
}

impl PendingTreeDefs {
    /// Queue a change the applier committed.
    pub fn push(&self, change: TreeDefChange) {
        self.changes
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push(change);
    }

    /// Whether a change waits.
    pub fn is_empty(&self) -> bool {
        self.changes
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_empty()
    }

    /// Apply every queued change to `cache`. The caller holds the cache's
    /// write lock, so two callers cannot apply out of order.
    pub fn apply_to(&self, cache: &mut PermissionCache) {
        let changes = std::mem::take(&mut *self.changes.lock().unwrap_or_else(|p| p.into_inner()));
        for change in changes {
            change.apply(cache);
        }
    }
}

#[cfg(test)]
#[path = "tree_defs_tests.rs"]
mod tests;
