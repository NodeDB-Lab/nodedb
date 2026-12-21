// SPDX-License-Identifier: BUSL-1.1

//! In-memory trigger registry.
//!
//! Loaded from the system catalog on startup. Updated by DDL handlers.
//! Queried by the trigger fire logic on every DML operation.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use crate::control::security::catalog::trigger_types::{
    StoredTrigger, TriggerExecutionMode, TriggerTiming,
};
use crate::event::interest::{Interest, InterestSlice};

type TriggerMap = HashMap<(nodedb_types::DatabaseId, u64, String), Vec<StoredTrigger>>;

/// In-memory trigger registry for fast lookup during DML.
///
/// Triggers are indexed by `(database_id, tenant_id, collection)` for efficient matching.
/// Thread-safe (RwLock) — reads are concurrent, writes are exclusive.
pub struct TriggerRegistry {
    /// (database_id, tenant_id, collection_name) → sorted list of triggers.
    by_collection: RwLock<TriggerMap>,
    /// Collections with an enabled trigger the Event Plane fires,
    /// republished after every change.
    interest: Arc<InterestSlice>,
}

impl Default for TriggerRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl TriggerRegistry {
    pub fn new() -> Self {
        Self {
            by_collection: RwLock::new(HashMap::new()),
            interest: InterestSlice::new(),
        }
    }

    /// The collections whose write events a trigger of this registry reads.
    pub fn interest(&self) -> Arc<InterestSlice> {
        Arc::clone(&self.interest)
    }

    /// Republish the collections with an enabled AFTER trigger the Event
    /// Plane fires. A SYNC trigger fires in the Control Plane write path and
    /// reads no write event.
    fn publish_interest(&self, map: &TriggerMap) {
        let mut interest = Interest::default();
        for ((database_id, _, collection), triggers) in map {
            let fired_from_events = triggers.iter().any(|t| {
                t.enabled
                    && t.timing == TriggerTiming::After
                    && t.execution_mode != TriggerExecutionMode::Sync
            });
            if fired_from_events {
                interest.insert(*database_id, collection);
            }
        }
        self.interest.publish(interest);
    }

    /// Load all triggers (all tenants) from the catalog on startup.
    pub fn load_all(&self, catalog: &crate::control::security::catalog::types::SystemCatalog) {
        let triggers = match catalog.load_all_triggers() {
            Ok(t) => t,
            Err(e) => {
                tracing::warn!(error = %e, "failed to load triggers from catalog");
                return;
            }
        };
        if triggers.is_empty() {
            return;
        }
        let mut map = match self.by_collection.write() {
            Ok(m) => m,
            Err(p) => p.into_inner(),
        };
        for trigger in triggers {
            let key = (
                trigger.database_id,
                trigger.tenant_id,
                trigger.collection.clone(),
            );
            map.entry(key).or_default().push(trigger);
        }
        for list in map.values_mut() {
            list.sort_by(|a, b| a.sort_key().cmp(&b.sort_key()));
        }
        self.publish_interest(&map);
        let count: usize = map.values().map(|v| v.len()).sum();
        tracing::info!(triggers = count, "loaded triggers from catalog");
    }

    /// Load all triggers for a tenant from the catalog.
    pub fn load_from_catalog(
        &self,
        catalog: &crate::control::security::catalog::types::SystemCatalog,
        tenant_id: u64,
    ) {
        let triggers = match catalog.load_triggers_for_tenant(tenant_id) {
            Ok(t) => t,
            Err(e) => {
                tracing::warn!(tenant_id, error = %e, "failed to load triggers");
                return;
            }
        };

        let mut map = match self.by_collection.write() {
            Ok(m) => m,
            Err(p) => p.into_inner(),
        };

        for trigger in triggers {
            let key = (
                trigger.database_id,
                trigger.tenant_id,
                trigger.collection.clone(),
            );
            map.entry(key).or_default().push(trigger);
        }

        // Sort each list by (priority, name) for deterministic execution order.
        for list in map.values_mut() {
            list.sort_by(|a, b| a.sort_key().cmp(&b.sort_key()));
        }
        self.publish_interest(&map);
    }

    /// Register a new trigger (called by CREATE TRIGGER DDL).
    pub fn register(&self, trigger: StoredTrigger) {
        let mut map = match self.by_collection.write() {
            Ok(m) => m,
            Err(p) => p.into_inner(),
        };
        // CREATE OR REPLACE can move a trigger between collections. Remove
        // the database-scoped identity from every collection before indexing
        // the replacement so it cannot fire from its former collection.
        for list in map.values_mut() {
            list.retain(|t| {
                !(t.database_id == trigger.database_id
                    && t.tenant_id == trigger.tenant_id
                    && t.name == trigger.name)
            });
        }
        let key = (
            trigger.database_id,
            trigger.tenant_id,
            trigger.collection.clone(),
        );
        let list = map.entry(key).or_default();
        list.push(trigger);
        list.sort_by(|a, b| a.sort_key().cmp(&b.sort_key()));
        self.publish_interest(&map);
    }

    /// Unregister a trigger (called by DROP TRIGGER DDL).
    pub fn unregister(&self, database_id: nodedb_types::DatabaseId, tenant_id: u64, name: &str) {
        let mut map = match self.by_collection.write() {
            Ok(m) => m,
            Err(p) => p.into_inner(),
        };
        for list in map.values_mut() {
            list.retain(|t| {
                !(t.database_id == database_id && t.tenant_id == tenant_id && t.name == name)
            });
        }
        self.publish_interest(&map);
    }

    /// Enable or disable a trigger.
    pub fn set_enabled(
        &self,
        database_id: nodedb_types::DatabaseId,
        tenant_id: u64,
        name: &str,
        enabled: bool,
    ) {
        let mut map = match self.by_collection.write() {
            Ok(m) => m,
            Err(p) => p.into_inner(),
        };
        for list in map.values_mut() {
            for t in list.iter_mut() {
                if t.database_id == database_id && t.tenant_id == tenant_id && t.name == name {
                    t.enabled = enabled;
                }
            }
        }
        self.publish_interest(&map);
    }

    /// Get all enabled triggers for a (database, tenant, collection) matching an event.
    ///
    /// Returns triggers sorted by (priority, name) — deterministic execution order.
    pub fn get_matching(
        &self,
        database_id: nodedb_types::DatabaseId,
        tenant_id: u64,
        collection: &str,
        event: DmlEvent,
    ) -> Vec<StoredTrigger> {
        let map = match self.by_collection.read() {
            Ok(m) => m,
            Err(p) => p.into_inner(),
        };
        let key = (database_id, tenant_id, collection.to_string());
        match map.get(&key) {
            Some(list) => list
                .iter()
                .filter(|t| t.enabled && matches_event(t, event))
                .cloned()
                .collect(),
            None => Vec::new(),
        }
    }

    /// Replace the entire in-memory trigger map with `rows`.
    /// Used by the catalog recovery sanity checker to repair
    /// a divergent registry by re-loading from redb. Callers
    /// keep their existing `&TriggerRegistry` reference.
    pub(crate) fn clear_and_install_all(&self, rows: Vec<StoredTrigger>) {
        let mut map = match self.by_collection.write() {
            Ok(m) => m,
            Err(p) => p.into_inner(),
        };
        map.clear();
        for trigger in rows {
            let key = (
                trigger.database_id,
                trigger.tenant_id,
                trigger.collection.clone(),
            );
            map.entry(key).or_default().push(trigger);
        }
        for list in map.values_mut() {
            list.sort_by(|a, b| a.sort_key().cmp(&b.sort_key()));
        }
        self.publish_interest(&map);
    }

    /// Deterministic snapshot of every trigger across every
    /// tenant, sorted by `(database_id, tenant_id, collection, name)` so the
    /// recovery sanity checker can diff against
    /// `catalog.load_all_triggers()` without caring about
    /// HashMap iteration order.
    pub fn snapshot_all(&self) -> Vec<StoredTrigger> {
        let map = match self.by_collection.read() {
            Ok(m) => m,
            Err(p) => p.into_inner(),
        };
        let mut result: Vec<StoredTrigger> = Vec::new();
        for list in map.values() {
            for t in list {
                result.push(t.clone());
            }
        }
        result.sort_by(|a, b| {
            (a.database_id.as_u64(), a.tenant_id, &a.collection, &a.name).cmp(&(
                b.database_id.as_u64(),
                b.tenant_id,
                &b.collection,
                &b.name,
            ))
        });
        result
    }

    /// List all triggers for a database and tenant (for SHOW TRIGGERS).
    pub fn list_for_tenant(
        &self,
        database_id: nodedb_types::DatabaseId,
        tenant_id: u64,
    ) -> Vec<StoredTrigger> {
        let map = match self.by_collection.read() {
            Ok(m) => m,
            Err(p) => p.into_inner(),
        };
        let mut result = Vec::new();
        for list in map.values() {
            for t in list {
                if t.database_id == database_id && t.tenant_id == tenant_id {
                    result.push(t.clone());
                }
            }
        }
        result
    }
}

/// DML event type for trigger matching.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DmlEvent {
    Insert,
    Update,
    Delete,
}

impl DmlEvent {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Insert => "INSERT",
            Self::Update => "UPDATE",
            Self::Delete => "DELETE",
        }
    }
}

fn matches_event(trigger: &StoredTrigger, event: DmlEvent) -> bool {
    match event {
        DmlEvent::Insert => trigger.events.on_insert,
        DmlEvent::Update => trigger.events.on_update,
        DmlEvent::Delete => trigger.events.on_delete,
    }
}

#[cfg(test)]
#[path = "registry_tests.rs"]
mod tests;
