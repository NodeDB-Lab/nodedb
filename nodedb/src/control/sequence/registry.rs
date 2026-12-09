// SPDX-License-Identifier: BUSL-1.1

//! In-memory sequence registry with lock-free counters.
//!
//! Loaded from catalog on startup. Provides nextval/currval/setval operations.
//! A server's registry draws values from ranges its reserver made durable.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock, RwLock};

use crate::control::security::catalog::sequence_types::{SequenceState, StoredSequence};
use crate::control::security::catalog::types::SystemCatalog;

use super::format::{self, FormatContext, ResetScope};
use super::gap_free::GapFreeManager;
use super::reserve::SequenceRangeReserver;
use super::types::{SequenceError, SequenceHandle};

/// In-memory registry of all sequences, keyed by
/// `"{database_id}:{tenant_id}:{name}"`.
///
/// Loaded from the system catalog on startup. `nextval` operates on lock-free
/// atomic counters — the RwLock is only held during create/drop/alter (DDL).
///
/// The database segment scopes the entry. Two databases in one tenant can hold
/// a same-named sequence, and a shared key makes both hand out one counter.
pub struct SequenceRegistry {
    /// Sequences keyed by `"{database_id}:{tenant_id}:{name}"`.
    pub(super) sequences: RwLock<HashMap<String, SequenceHandle>>,
    /// GAP_FREE reservation manager (shared across all sequences).
    gap_free: GapFreeManager,
    /// Makes a committed sequence's values durable before they leave this node.
    /// A registry with none counts in memory.
    pub(super) reserver: OnceLock<Arc<dyn SequenceRangeReserver>>,
}

impl SequenceRegistry {
    pub fn new() -> Self {
        Self {
            sequences: RwLock::new(HashMap::new()),
            gap_free: GapFreeManager::new(),
            reserver: OnceLock::new(),
        }
    }

    /// Install `def` at the counter the catalog row `state` holds.
    pub fn create_at(
        &self,
        def: StoredSequence,
        state: Option<SequenceState>,
    ) -> Result<(), SequenceError> {
        let key = registry_key(def.database_id, def.tenant_id, &def.name);
        let mut map = self.sequences.write().unwrap_or_else(|p| p.into_inner());
        if map.contains_key(&key) {
            return Err(SequenceError::AlreadyExists {
                name: def.name.clone(),
            });
        }
        map.insert(key, SequenceHandle::new(def, state));
        Ok(())
    }

    /// Access the GAP_FREE manager (for commit/rollback from transaction lifecycle).
    pub fn gap_free_manager(&self) -> &GapFreeManager {
        &self.gap_free
    }

    /// Replace every sequence with the catalog's definitions and states.
    ///
    /// `unchanged(database_id, tenant_id, name)` reports a sequence whose
    /// definition and state the replace left as they were. Its live handle
    /// stays: the counter holds values this node issued that the catalog
    /// never saw, and rebuilding it from the catalog reissues them.
    pub fn reload_from_catalog(
        &self,
        catalog: &SystemCatalog,
        unchanged: impl Fn(u64, u64, &str) -> bool,
    ) -> crate::Result<()> {
        let mut loaded = Vec::new();
        for def in catalog.load_all_sequences()? {
            let keep = unchanged(def.database_id, def.tenant_id, &def.name);
            let state = catalog.get_sequence_state(def.database_id, def.tenant_id, &def.name)?;
            loaded.push((def, keep, state));
        }
        let mut map = self.sequences.write().unwrap_or_else(|p| p.into_inner());
        let mut live = std::mem::take(&mut *map);
        for (def, keep, state) in loaded {
            let key = registry_key(def.database_id, def.tenant_id, &def.name);
            let handle = match live.remove(&key) {
                Some(handle) if keep => handle,
                _ => SequenceHandle::new(def, state),
            };
            map.insert(key, handle);
        }
        Ok(())
    }

    /// Load all sequences from the catalog on startup.
    pub fn load_from_catalog(&self, catalog: &SystemCatalog) -> crate::Result<()> {
        let all_defs = catalog.load_all_sequences()?;
        let mut loaded = Vec::with_capacity(all_defs.len());
        for def in all_defs {
            let state = catalog.get_sequence_state(def.database_id, def.tenant_id, &def.name)?;
            loaded.push((def, state));
        }

        let mut map = self.sequences.write().unwrap_or_else(|p| p.into_inner());
        for (def, state) in loaded {
            let key = registry_key(def.database_id, def.tenant_id, &def.name);
            map.insert(key, SequenceHandle::new(def, state));
        }
        Ok(())
    }

    /// Create a new sequence. Returns error if it already exists.
    pub fn create(&self, def: StoredSequence) -> Result<(), SequenceError> {
        self.create_at(def, None)
    }

    /// Remove a sequence. Returns error if not found.
    pub fn remove(
        &self,
        database_id: u64,
        tenant_id: u64,
        name: &str,
    ) -> Result<(), SequenceError> {
        let key = registry_key(database_id, tenant_id, name);
        let mut map = self.sequences.write().unwrap_or_else(|p| p.into_inner());

        if map.remove(&key).is_none() {
            return Err(SequenceError::NotFound {
                name: name.to_string(),
            });
        }
        Ok(())
    }

    /// Get the next value from a sequence (lock-free on the hot path).
    ///
    /// Falls back to this connection's ephemeral overlay (see
    /// `ddl_overlay::resolve`) when the shared map has no entry yet — a
    /// `CREATE SEQUENCE` this same transaction has buffered but not
    /// committed.
    pub fn nextval(
        &self,
        database_id: u64,
        tenant_id: u64,
        name: &str,
    ) -> Result<i64, SequenceError> {
        if let Some(value) = self.next_reserved(database_id, tenant_id, name)? {
            return Ok(value);
        }
        let key = registry_key(database_id, tenant_id, name);
        let map = self.sequences.read().unwrap_or_else(|p| p.into_inner());
        if let Some(handle) = map.get(&key) {
            self.check_period_reset(handle);
            return handle.nextval();
        }
        drop(map);
        super::ddl_overlay::resolve(database_id, tenant_id, name, |handle| {
            self.check_period_reset(handle);
            handle.nextval()
        })
        .unwrap_or_else(|| {
            Err(SequenceError::NotFound {
                name: name.to_string(),
            })
        })
    }

    /// Get the next value, returning a formatted string if format is defined.
    ///
    /// Returns `Ok(SequenceValue::Int(i64))` for plain sequences, or
    /// `Ok(SequenceValue::Formatted(String))` for sequences with FORMAT.
    pub fn nextval_formatted(
        &self,
        database_id: u64,
        tenant_id: u64,
        name: &str,
        tenant_code: &str,
        session_vars: &std::collections::HashMap<String, String>,
    ) -> Result<SequenceValue, SequenceError> {
        let reserved = self.next_reserved(database_id, tenant_id, name)?;
        let key = registry_key(database_id, tenant_id, name);
        let map = self.sequences.read().unwrap_or_else(|p| p.into_inner());
        if let Some(handle) = map.get(&key) {
            let raw = match reserved {
                Some(raw) => raw,
                None => {
                    self.check_period_reset(handle);
                    handle.nextval()?
                }
            };
            return Ok(Self::format_nextval(handle, raw, tenant_code, session_vars));
        }
        drop(map);
        super::ddl_overlay::resolve(
            database_id,
            tenant_id,
            name,
            |handle| -> Result<SequenceValue, SequenceError> {
                self.check_period_reset(handle);
                let raw = handle.nextval()?;
                Ok(Self::format_nextval(handle, raw, tenant_code, session_vars))
            },
        )
        .unwrap_or_else(|| {
            Err(SequenceError::NotFound {
                name: name.to_string(),
            })
        })
    }

    /// Format a freshly-advanced `raw` value per `handle`'s `FORMAT` template,
    /// or return it unformatted when the sequence has none.
    fn format_nextval(
        handle: &SequenceHandle,
        raw: i64,
        tenant_code: &str,
        session_vars: &std::collections::HashMap<String, String>,
    ) -> SequenceValue {
        match &handle.def.format_template {
            Some(tokens) => {
                let ctx = FormatContext::now(raw, tenant_code, session_vars);
                SequenceValue::Formatted(format::format_sequence_value(tokens, &ctx))
            }
            None => SequenceValue::Int(raw),
        }
    }

    /// Peek at the next value without consuming it.
    pub fn next_preview(
        &self,
        database_id: u64,
        tenant_id: u64,
        name: &str,
        tenant_code: &str,
        session_vars: &std::collections::HashMap<String, String>,
    ) -> Result<SequenceValue, SequenceError> {
        let key = registry_key(database_id, tenant_id, name);
        let map = self.sequences.read().unwrap_or_else(|p| p.into_inner());

        let handle = map.get(&key).ok_or_else(|| SequenceError::NotFound {
            name: name.to_string(),
        })?;

        let next_raw = handle.current_value() + handle.def.increment;

        match &handle.def.format_template {
            Some(tokens) => {
                let ctx = FormatContext::now(next_raw, tenant_code, session_vars);
                let formatted = format::format_sequence_value(tokens, &ctx);
                Ok(SequenceValue::Formatted(formatted))
            }
            None => Ok(SequenceValue::Int(next_raw)),
        }
    }

    /// Check and apply period reset if the reset scope has changed period.
    fn check_period_reset(&self, handle: &SequenceHandle) {
        if handle.def.reset_scope == ResetScope::Never {
            return;
        }

        let dt = nodedb_types::NdbDateTime::now();
        let c = dt.components();
        let new_pk =
            format::compute_period_key(&handle.def.reset_scope, c.year as u16, c.month, c.day);
        handle.check_period_reset(&new_pk);
    }

    /// Get N values from a sequence in one atomic batch.
    pub fn nextval_batch(
        &self,
        database_id: u64,
        tenant_id: u64,
        name: &str,
        n: usize,
    ) -> Result<Vec<i64>, SequenceError> {
        if self.reserver.get().is_some() {
            let mut values = Vec::with_capacity(n);
            for _ in 0..n {
                values.push(self.nextval(database_id, tenant_id, name)?);
            }
            return Ok(values);
        }
        let key = registry_key(database_id, tenant_id, name);
        let map = self.sequences.read().unwrap_or_else(|p| p.into_inner());
        let handle = map.get(&key).ok_or_else(|| SequenceError::NotFound {
            name: name.to_string(),
        })?;
        handle.nextval_batch(n)
    }

    /// Read this NODE's counter — the last value any session on this node
    /// allocated. SQL `currval` is session-scoped and does not read this;
    /// range allocation and diagnostics do.
    pub fn node_current_value(
        &self,
        database_id: u64,
        tenant_id: u64,
        name: &str,
    ) -> Result<i64, SequenceError> {
        let key = registry_key(database_id, tenant_id, name);
        let map = self.sequences.read().unwrap_or_else(|p| p.into_inner());
        if let Some(handle) = map.get(&key) {
            return handle.currval();
        }
        drop(map);
        super::ddl_overlay::resolve(database_id, tenant_id, name, SequenceHandle::currval)
            .unwrap_or_else(|| {
                Err(SequenceError::NotFound {
                    name: name.to_string(),
                })
            })
    }

    /// Set the counter to a specific value.
    pub fn setval(
        &self,
        database_id: u64,
        tenant_id: u64,
        name: &str,
        value: i64,
    ) -> Result<i64, SequenceError> {
        if self.publish_state(database_id, tenant_id, name, value, true)? {
            return Ok(value);
        }
        let key = registry_key(database_id, tenant_id, name);
        let map = self.sequences.read().unwrap_or_else(|p| p.into_inner());
        if let Some(handle) = map.get(&key) {
            return handle.setval(value);
        }
        drop(map);
        super::ddl_overlay::resolve(database_id, tenant_id, name, |handle| handle.setval(value))
            .unwrap_or_else(|| {
                Err(SequenceError::NotFound {
                    name: name.to_string(),
                })
            })
    }

    /// Restart a sequence at a new value (ALTER SEQUENCE ... RESTART WITH).
    pub fn restart(
        &self,
        database_id: u64,
        tenant_id: u64,
        name: &str,
        restart_value: i64,
    ) -> Result<(), SequenceError> {
        let key = registry_key(database_id, tenant_id, name);
        let map = self.sequences.read().unwrap_or_else(|p| p.into_inner());

        let handle = map.get(&key).ok_or_else(|| SequenceError::NotFound {
            name: name.to_string(),
        })?;

        handle.restart_at(restart_value)?;
        Ok(())
    }

    /// List a tenant's sequences in one database. Returns (name,
    /// current_value, is_called).
    pub fn list(&self, database_id: u64, tenant_id: u64) -> Vec<(String, i64, bool)> {
        let prefix = format!("{database_id}:{tenant_id}:");
        let map = self.sequences.read().unwrap_or_else(|p| p.into_inner());

        map.iter()
            .filter(|(k, _)| k.starts_with(&prefix))
            .map(|(_, handle)| {
                (
                    handle.def.name.clone(),
                    handle.current_value(),
                    handle.is_called(),
                )
            })
            .collect()
    }

    /// Read-lock the sequences map (for GAP_FREE rollback access).
    pub fn sequences_read(
        &self,
    ) -> std::sync::RwLockReadGuard<'_, HashMap<String, SequenceHandle>> {
        self.sequences.read().unwrap_or_else(|p| p.into_inner())
    }

    /// Check if a sequence exists, including one this connection has
    /// buffered a not-yet-committed `CREATE SEQUENCE` for.
    pub fn exists(&self, database_id: u64, tenant_id: u64, name: &str) -> bool {
        let key = registry_key(database_id, tenant_id, name);
        let map = self.sequences.read().unwrap_or_else(|p| p.into_inner());
        if map.contains_key(&key) {
            return true;
        }
        drop(map);
        super::ddl_overlay::resolve(database_id, tenant_id, name, |_| ()).is_some()
    }

    /// Get a sequence definition (for SHOW SEQUENCES detail), including one
    /// this connection has buffered a not-yet-committed `CREATE SEQUENCE` for.
    pub fn get_def(&self, database_id: u64, tenant_id: u64, name: &str) -> Option<StoredSequence> {
        let key = registry_key(database_id, tenant_id, name);
        let map = self.sequences.read().unwrap_or_else(|p| p.into_inner());
        if let Some(handle) = map.get(&key) {
            return Some(handle.def.clone());
        }
        drop(map);
        super::ddl_overlay::resolve(database_id, tenant_id, name, |handle| handle.def.clone())
    }

    /// Reset all sequences attached to a collection back to their start values.
    ///
    /// Used by `TRUNCATE ... RESTART IDENTITY`. Finds all sequences whose names
    /// match the implicit pattern `{collection}_{field}_seq` for the given
    /// database and tenant, and resets each to its `start_value`.
    pub fn restart_sequences_for_collection(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
    ) -> Result<(), SequenceError> {
        // A plan names a named database's collection by its qualified name. The
        // implicit sequence's name holds the bare one.
        let collection = nodedb_types::CollectionKey::from_qualified_str(
            nodedb_types::DatabaseId::new(database_id),
            collection,
        )
        .map_or(collection, |key| key.name());
        let prefix = format!("{database_id}:{tenant_id}:{collection}_");
        let suffix = "_seq";
        // The lock never spans a propose, whose apply can take it for write.
        let matching: Vec<(String, i64)> = self
            .sequences
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .filter(|(key, handle)| key.starts_with(&prefix) && handle.def.name.ends_with(suffix))
            .map(|(_, handle)| (handle.def.name.clone(), handle.def.start_value))
            .collect();
        for (name, start) in matching {
            if !self.publish_state(database_id, tenant_id, &name, start, false)? {
                self.restart(database_id, tenant_id, &name, start)?;
            }
        }
        Ok(())
    }
}

impl Default for SequenceRegistry {
    fn default() -> Self {
        Self::new()
    }
}

/// Return type for `nextval_formatted` — either raw integer or formatted string.
#[derive(Debug, Clone)]
pub enum SequenceValue {
    /// Raw integer value (no format template).
    Int(i64),
    /// Formatted string (format template resolved).
    Formatted(String),
}

pub(crate) fn registry_key(database_id: u64, tenant_id: u64, name: &str) -> String {
    format!("{database_id}:{tenant_id}:{name}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::catalog_entry::CatalogEntry;
    use crate::control::server::shared::session::{conn_scope, ddl_buffer};

    fn put(database_id: u64, tenant_id: u64, name: &str) -> CatalogEntry {
        CatalogEntry::PutSequence(Box::new(StoredSequence::new(
            database_id,
            tenant_id,
            name.to_owned(),
            "alice".into(),
        )))
    }

    #[tokio::test]
    async fn shared_map_miss_falls_back_to_a_buffered_create() {
        let registry = SequenceRegistry::new();
        conn_scope::scoped(async {
            ddl_buffer::activate();
            assert!(ddl_buffer::try_buffer(put(4, 1, "orders_seq")));

            assert!(registry.exists(4, 1, "orders_seq"));
            assert_eq!(
                registry.get_def(4, 1, "orders_seq").map(|d| d.name),
                Some("orders_seq".to_owned())
            );
            assert_eq!(registry.nextval(4, 1, "orders_seq").unwrap(), 1);
            assert_eq!(registry.nextval(4, 1, "orders_seq").unwrap(), 2);
            assert_eq!(registry.node_current_value(4, 1, "orders_seq").unwrap(), 2);
            assert_eq!(registry.setval(4, 1, "orders_seq", 10).unwrap(), 10);
            assert_eq!(registry.node_current_value(4, 1, "orders_seq").unwrap(), 10);
        })
        .await;
    }

    #[tokio::test]
    async fn shared_map_entry_wins_over_a_buffered_create_of_the_same_name() {
        let registry = SequenceRegistry::new();
        registry
            .create(StoredSequence::new(
                4,
                1,
                "orders_seq".into(),
                "alice".into(),
            ))
            .unwrap();
        registry.nextval(4, 1, "orders_seq").unwrap(); // advances the shared handle to 1

        conn_scope::scoped(async {
            ddl_buffer::activate();
            assert!(ddl_buffer::try_buffer(put(4, 1, "orders_seq")));
            // The shared (committed) handle already has this name, so the
            // buffered fallback must never shadow it with a fresh counter.
            assert_eq!(registry.nextval(4, 1, "orders_seq").unwrap(), 2);
        })
        .await;
    }

    /// One name, two databases, one tenant: each database gets its own
    /// counter. Drop the `database_id` segment from the key and this fails.
    #[test]
    fn two_databases_hold_separate_counters_for_one_name() {
        let registry = SequenceRegistry::new();
        registry
            .create(StoredSequence::new(1, 7, "order_id".into(), "alice".into()))
            .unwrap();
        registry
            .create(StoredSequence::new(2, 7, "order_id".into(), "alice".into()))
            .unwrap();

        assert_eq!(registry.nextval(1, 7, "order_id").unwrap(), 1);
        assert_eq!(registry.nextval(1, 7, "order_id").unwrap(), 2);
        assert_eq!(
            registry.nextval(2, 7, "order_id").unwrap(),
            1,
            "the second database starts its own count"
        );

        assert_eq!(registry.list(1, 7).len(), 1);
        assert_eq!(registry.list(2, 7).len(), 1);

        registry.remove(1, 7, "order_id").unwrap();
        assert!(!registry.exists(1, 7, "order_id"));
        assert!(registry.exists(2, 7, "order_id"));
    }

    #[tokio::test]
    async fn no_buffer_and_no_shared_entry_is_not_found() {
        let registry = SequenceRegistry::new();
        conn_scope::scoped(async {
            assert!(!registry.exists(4, 1, "ghost_seq"));
            assert!(registry.get_def(4, 1, "ghost_seq").is_none());
            assert!(matches!(
                registry.nextval(4, 1, "ghost_seq"),
                Err(SequenceError::NotFound { .. })
            ));
        })
        .await;
    }

    #[test]
    fn load_from_catalog_propagates_state_read_error_instead_of_resetting() {
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = SystemCatalog::open(&dir.path().join("seq-load.redb")).expect("catalog");
        let def = StoredSequence::new(0, 1, "invoice_seq".into(), "alice".into());
        catalog.put_sequence(&def).expect("put sequence");
        catalog
            .put_sequence_state(&SequenceState {
                database_id: 0,
                tenant_id: 1,
                name: "invoice_seq".into(),
                current_value: 42,
                is_called: true,
                epoch: 1,
                period_key: String::new(),
                reservation: None,
            })
            .expect("put sequence state");

        let ok_registry = SequenceRegistry::new();
        ok_registry
            .load_from_catalog(&catalog)
            .expect("valid sequence state loads");
        assert_eq!(ok_registry.nextval(0, 1, "invoice_seq").unwrap(), 43);

        catalog.put_corrupt_sequence_state_for_test(0, 1, "invoice_seq", &[0xFF, 0x00, 0xFE]);

        let failing_registry = SequenceRegistry::new();
        let err = failing_registry
            .load_from_catalog(&catalog)
            .expect_err("corrupt sequence state must return error instead of resetting to start");
        assert!(matches!(err, crate::Error::Storage { .. }), "{err:?}");
        assert!(
            !failing_registry.exists(0, 1, "invoice_seq"),
            "failed catalog load must not install a reset sequence counter"
        );
    }
}
