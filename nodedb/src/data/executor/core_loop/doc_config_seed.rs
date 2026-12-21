// SPDX-License-Identifier: BUSL-1.1

//! Boot-time seeding of the per-core `doc_configs` schema registry.
//!
//! WAL redo replay (`CoreLoop::replay_all_wal`) runs synchronously on the
//! Data Plane core thread, before the core ever processes an SPSC request
//! — including the `DocumentOp::Register` broadcasts that normally
//! populate `doc_configs`. Left unseeded, strict (Binary Tuple) document
//! collections replay through the schemaless fallback path in `apply_put`
//! and get re-persisted as raw MessagePack, corrupting the strict store's
//! O(1) field layout.
//!
//! [`CoreLoop::seed_doc_configs`] closes that gap: it is called with the
//! catalog-sourced `CollectionConfig` registry (built by
//! `crate::bootstrap::data_plane::load_doc_config_registry`) immediately
//! before `replay_all_wal`, so every strict collection redo-replays
//! through its real schema and reproduces the same stored bytes a live
//! write would.

use crate::engine::document::store::CollectionConfig;
use crate::types::{DatabaseId, TenantId};

use super::doc_config_key::{DocConfigKey, DocConfigRef};
use super::state::CoreLoop;

/// Public so the integration-test harness can build the same seed production
/// builds; it spawns cores through its own path and would otherwise have no way
/// to reconstruct them faithfully.
pub type DocConfigSeedEntry = (DocConfigKey, CollectionConfig);

impl CoreLoop {
    /// Insert every `(database, tenant, collection) -> CollectionConfig` entry
    /// into `doc_configs`. Called once at core startup, before WAL replay.
    ///
    /// The catalog row can stand apart from this core's rows after a restart
    /// inside a conversion, so each entry takes the mode its rows hold. A
    /// record that does not read keeps the catalog mode and files an error.
    pub fn seed_doc_configs(&mut self, entries: &[DocConfigSeedEntry]) {
        for (key, config) in entries {
            let config = self.resolve_seeded_config(key, config);
            // WAL replay tokenizes the collection's text with the analysis
            // its catalog records name, as a live write after a Register
            // does. A write error keeps the held analysis and files an error.
            // The Register the boot rehydrate sends installs it again.
            if let Err(error) =
                self.install_text_analysis(key.0, key.1, &key.2, &config.text_fields)
            {
                tracing::error!(
                    core = self.core_id,
                    collection = %key.2,
                    %error,
                    "boot seed: the collection's full-text analysis did not install"
                );
            }
            self.doc_configs.insert(key.clone(), config);
        }
    }

    /// Insert soft-dropped (`!is_active`) collection configs into the
    /// replay-only fallback map. Cleared once WAL replay completes.
    pub fn seed_dropped_doc_configs(&mut self, entries: &[DocConfigSeedEntry]) {
        for (key, config) in entries {
            let config = self.resolve_seeded_config(key, config);
            self.redo_apply
                .dropped_doc_configs
                .insert(key.clone(), config);
        }
    }

    /// Drop every soft-dropped collection config once WAL replay ends.
    pub(crate) fn forget_dropped_doc_configs(&mut self) {
        self.redo_apply.dropped_doc_configs.clear();
    }

    /// Look up a soft-dropped collection config held for WAL replay.
    pub(in crate::data::executor) fn replay_dropped_doc_config(
        &self,
        key: &DocConfigKey,
    ) -> Option<&CollectionConfig> {
        self.redo_apply.dropped_doc_configs.get(key)
    }

    /// Borrowed zero-alloc lookup in [`Self::replay_dropped_doc_config`].
    pub(in crate::data::executor) fn replay_dropped_doc_config_of(
        &self,
        database_id: DatabaseId,
        tenant_id: TenantId,
        collection: &str,
    ) -> Option<&CollectionConfig> {
        self.redo_apply.dropped_doc_configs.get(&DocConfigRef {
            database_id,
            tenant_id,
            collection,
        })
    }

    fn resolve_seeded_config(
        &self,
        key: &DocConfigKey,
        config: &CollectionConfig,
    ) -> CollectionConfig {
        let mut config = config.clone();
        match self.resolve_storage_mode(
            key.0,
            key.1.as_u64(),
            &key.2,
            &config.storage_mode,
            config.enforcement.storage_conversion.as_ref(),
            config.incarnation,
        ) {
            Ok(mode) => config.storage_mode = mode,
            Err(error) => {
                tracing::error!(
                    core = self.core_id,
                    collection = %key.2,
                    %error,
                    "boot seed: the collection's storage conversion record does not read"
                );
            }
        }
        config
    }
}

#[cfg(test)]
#[path = "doc_config_seed_tests.rs"]
mod tests;
