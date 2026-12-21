// SPDX-License-Identifier: BUSL-1.1

//! In-memory index of each collection's DEFINE EVENT definitions.
//!
//! The Event Plane reads a collection's event definitions for every write
//! event. It must not read redb, so it reads this index instead.
//!
//! [`SystemCatalog`](super::system_catalog::SystemCatalog) owns the index and
//! keeps it in step with the committed `COLLECTIONS` table:
//! - `open` and `migrate_collections` rebuild it from every committed
//!   collection row (`reload_event_definitions`);
//! - `put_collection` and `put_collection_if_absent` install a row after the
//!   redb commit succeeds;
//! - `delete_collection` removes a row after the redb commit succeeds.
//!
//! Every collection writer goes through those functions: the replicated
//! catalog apply, the single-node fallback, transaction COMMIT, catalog
//! restore, and maintenance writers. DDL a transaction stages lives in the
//! catalog overlay and never reaches the table before COMMIT, so the index
//! holds committed definitions only.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use nodedb_types::DatabaseId;

use redb::{ReadableDatabase, ReadableTable};

use crate::event::interest::{Interest, InterestSlice};

use super::collection::StoredCollection;
use super::collection_constraints::EventDefinition;
use super::system_catalog::SystemCatalog;
use super::tables::COLLECTIONS;
use super::types::catalog_err;

/// `(database, tenant, collection)`.
type IndexKey = (DatabaseId, u64, String);

/// Committed event definitions by collection. Send + Sync. A reader clones
/// the definitions out and holds no lock afterwards.
#[derive(Debug, Default)]
pub struct EventDefsIndex {
    by_collection: RwLock<HashMap<IndexKey, Arc<[EventDefinition]>>>,
    /// The collections with definitions, republished after every change.
    interest: Arc<InterestSlice>,
}

impl EventDefsIndex {
    pub fn new() -> Self {
        Self::default()
    }

    /// The collections whose write events a definition of this index reads.
    pub fn interest(&self) -> Arc<InterestSlice> {
        Arc::clone(&self.interest)
    }

    /// Republish the collections that carry definitions.
    fn publish_interest(&self, map: &HashMap<IndexKey, Arc<[EventDefinition]>>) {
        let mut interest = Interest::default();
        for (database_id, _, collection) in map.keys() {
            interest.insert(*database_id, collection);
        }
        self.interest.publish(interest);
    }

    /// Replace the whole index with the definitions of `rows`, each keyed
    /// under the database its table row is stored in.
    pub fn load_all(&self, rows: &[(DatabaseId, StoredCollection)]) {
        let mut map = HashMap::new();
        for (database_id, row) in rows {
            if let Some(defs) = active_defs(row) {
                map.insert(key_of(*database_id, row), defs);
            }
        }
        let mut current = self.write();
        *current = map;
        self.publish_interest(&current);
    }

    /// Record `row`, committed under `database_id`. An inactive row, or a
    /// row with no event definitions, removes the collection's entry.
    pub fn install(&self, database_id: DatabaseId, row: &StoredCollection) {
        let key = key_of(database_id, row);
        let mut map = self.write();
        match active_defs(row) {
            Some(defs) => {
                map.insert(key, defs);
            }
            None => {
                map.remove(&key);
            }
        }
        self.publish_interest(&map);
    }

    /// Forget a collection whose row was deleted.
    pub fn remove(&self, database_id: DatabaseId, tenant_id: u64, collection: &str) {
        let mut map = self.write();
        map.remove(&(database_id, tenant_id, collection.to_owned()));
        self.publish_interest(&map);
    }

    /// The committed event definitions of a collection. `None` when it has
    /// none.
    pub fn get(
        &self,
        database_id: DatabaseId,
        tenant_id: u64,
        collection: &str,
    ) -> Option<Arc<[EventDefinition]>> {
        let map = self
            .by_collection
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        map.get(&(database_id, tenant_id, collection.to_owned()))
            .cloned()
    }

    fn write(&self) -> std::sync::RwLockWriteGuard<'_, HashMap<IndexKey, Arc<[EventDefinition]>>> {
        self.by_collection
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl SystemCatalog {
    /// The collections with committed DEFINE EVENT definitions.
    pub fn event_definition_interest(&self) -> Arc<InterestSlice> {
        self.event_defs.interest()
    }

    /// Rebuild the event-definition index from every committed collection
    /// row, keyed by the database each row is stored under.
    pub fn reload_event_definitions(&self) -> crate::Result<()> {
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("read txn", e))?;
        let table = read_txn
            .open_table(COLLECTIONS)
            .map_err(|e| catalog_err("open collections", e))?;
        let mut rows = Vec::new();
        for entry in table
            .iter()
            .map_err(|e| catalog_err("iterate collections", e))?
        {
            let (key, value) = entry.map_err(|e| catalog_err("read collection", e))?;
            let (database_id, _) = key.value();
            let row: StoredCollection = zerompk::from_msgpack(value.value())
                .map_err(|e| catalog_err("deser collection", e))?;
            rows.push((DatabaseId::new(database_id), row));
        }
        self.event_defs.load_all(&rows);
        Ok(())
    }

    /// The committed DEFINE EVENT definitions of a collection. Reads memory
    /// only. `None` when the collection has none.
    pub fn event_definitions(
        &self,
        database_id: DatabaseId,
        tenant_id: u64,
        collection: &str,
    ) -> Option<Arc<[EventDefinition]>> {
        self.event_defs.get(database_id, tenant_id, collection)
    }
}

fn key_of(database_id: DatabaseId, row: &StoredCollection) -> IndexKey {
    (database_id, row.tenant_id, row.name.clone())
}

/// The definitions an active row carries. `None` for an inactive row or an
/// empty list.
fn active_defs(row: &StoredCollection) -> Option<Arc<[EventDefinition]>> {
    (row.is_active && !row.event_defs.is_empty()).then(|| Arc::from(row.event_defs.as_slice()))
}

#[cfg(test)]
#[path = "event_defs_index_tests.rs"]
mod tests;
