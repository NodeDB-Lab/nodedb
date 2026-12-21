// SPDX-License-Identifier: BUSL-1.1

//! The set of databases that refuse client writes: every mirror that is not
//! promoted.
//!
//! Every write gate reads this set, so a write to any other database pays one
//! map lookup and no catalog read. The catalog is the source of truth. The set
//! follows it through the metadata applier's synchronous post-apply, which
//! runs before the applied index moves, so a reader at a metadata floor sees
//! the descriptor at that floor. Boot and a metadata image install rebuild the
//! whole set.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};

use nodedb_types::{DatabaseId, MirrorStatus};

use crate::control::security::catalog::SystemCatalog;
use crate::control::security::catalog::database_types::DatabaseDescriptor;

fn is_bootstrapping(descriptor: &DatabaseDescriptor) -> bool {
    descriptor
        .mirror_origin
        .as_ref()
        .is_some_and(|origin| matches!(origin.status, MirrorStatus::Bootstrapping { .. }))
}

/// Names of the databases that refuse client writes, by id.
#[derive(Debug, Default)]
pub struct MirrorFence {
    read_only: RwLock<HashMap<DatabaseId, Arc<str>>>,
    /// The mirrors still taking their first capture. Their re-issue is the one
    /// unstamped writer a mirror admits.
    bootstrapping: RwLock<HashSet<DatabaseId>>,
}

/// The name a read-only database goes by, or `None` for a writable one.
fn read_only_name(descriptor: &DatabaseDescriptor) -> Option<Arc<str>> {
    let origin = descriptor.mirror_origin.as_ref()?;
    match origin.status {
        MirrorStatus::Promoted => None,
        MirrorStatus::Bootstrapping { .. }
        | MirrorStatus::Following
        | MirrorStatus::Degraded
        | MirrorStatus::Disconnected
        | MirrorStatus::Promoting { .. }
        | MirrorStatus::Failed { .. } => Some(Arc::from(descriptor.name.as_str())),
    }
}

impl MirrorFence {
    pub fn new() -> Self {
        Self::default()
    }

    /// The database's name when it refuses client writes.
    pub fn read_only_name(&self, database_id: DatabaseId) -> Option<Arc<str>> {
        self.read_only
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&database_id)
            .cloned()
    }

    /// Whether the database is a mirror that is not promoted. Its rows and its
    /// schema arrive through the log, so no local loop changes them.
    pub fn is_read_only(&self, database_id: DatabaseId) -> bool {
        self.read_only
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .contains_key(&database_id)
    }

    /// Every database that is a mirror and not promoted, for a local loop that
    /// names what it skips to a Data Plane core.
    pub fn read_only_ids(&self) -> Vec<u64> {
        self.read_only
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .keys()
            .map(|database| database.as_u64())
            .collect()
    }

    /// Whether the database still takes its first capture.
    pub fn is_bootstrapping(&self, database_id: DatabaseId) -> bool {
        self.bootstrapping
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .contains(&database_id)
    }

    fn follow_bootstrap(&self, descriptor: &DatabaseDescriptor) {
        let mut bootstrapping = self
            .bootstrapping
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if is_bootstrapping(descriptor) {
            bootstrapping.insert(descriptor.id);
        } else {
            bootstrapping.remove(&descriptor.id);
        }
    }

    /// Follow one applied descriptor.
    pub fn apply_descriptor(&self, descriptor: &DatabaseDescriptor) {
        self.follow_bootstrap(descriptor);
        let mut read_only = self
            .read_only
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match read_only_name(descriptor) {
            Some(name) => {
                read_only.insert(descriptor.id, name);
            }
            None => {
                read_only.remove(&descriptor.id);
            }
        }
    }

    /// Follow one applied database drop.
    pub fn remove(&self, database_id: DatabaseId) {
        self.read_only
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&database_id);
        self.bootstrapping
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&database_id);
    }

    /// Replace the set with what `catalog` holds.
    ///
    /// A read error leaves the set unchanged, and the caller refuses to
    /// continue: a set that misses a mirror admits writes to it.
    pub fn load_from_catalog(&self, catalog: &SystemCatalog) -> crate::Result<()> {
        let mut loaded = HashMap::new();
        let mut bootstrapping = HashSet::new();
        for descriptor in catalog.list_databases()? {
            if let Some(name) = read_only_name(&descriptor) {
                loaded.insert(descriptor.id, name);
            }
            if is_bootstrapping(&descriptor) {
                bootstrapping.insert(descriptor.id);
            }
        }
        *self
            .bootstrapping
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = bootstrapping;
        *self
            .read_only
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = loaded;
        Ok(())
    }

    /// Fence `database_id` with no catalog row behind it.
    #[cfg(test)]
    pub(crate) fn mark_read_only_for_test(&self, database_id: DatabaseId, name: &str) {
        self.read_only
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(database_id, Arc::from(name));
    }
}

#[cfg(test)]
#[path = "fence_tests.rs"]
mod tests;
