// SPDX-License-Identifier: BUSL-1.1

//! `DocumentOp::Register` — bind a document collection's secondary-index /
//! storage-mode / enforcement configuration into this core's in-memory
//! `doc_configs`, and rehydrate any persisted CRDT conflict policy.

use tracing::{debug, warn};

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;

/// Parameters for [`CoreLoop::execute_register_document_collection`].
pub(in crate::data::executor) struct RegisterDocumentCollectionParams<'a> {
    pub tid: u64,
    pub collection: &'a str,
    pub indexes: &'a [nodedb_physical::physical_plan::RegisteredIndex],
    pub crdt_enabled: bool,
    pub storage_mode: &'a nodedb_physical::physical_plan::StorageMode,
    pub enforcement: &'a nodedb_physical::physical_plan::EnforcementOptions,
    pub bitemporal: bool,
    /// Durable CRDT conflict-resolution policy (JSON-serialized
    /// `CollectionPolicy`), persisted on the collection's catalog record.
    /// `Some` rehydrates this core's `PolicyRegistry` so the policy survives
    /// register/reboot instead of falling back to `CollectionPolicy::ephemeral()`.
    pub conflict_policy: Option<&'a str>,
    /// Declared columns + designated `TIME_KEY` when this is a timeseries
    /// collection; `None` for every other engine.
    pub timeseries: Option<&'a nodedb_physical::physical_plan::TimeseriesSchema>,
    /// Vector-primary access-path config when this is a
    /// `WITH (primary='vector')` collection; `None` for every other engine.
    /// The read path decodes this collection's sparse rows as `zerompk`
    /// TAGGED sidecars solely on the strength of this marker.
    pub vector_primary: Option<&'a nodedb_types::VectorPrimaryConfig>,
    /// Declared `VECTOR(n)` columns of a schemaless collection, as
    /// `(column, n)`. Empty for every other collection.
    pub vector_fields: &'a [(String, usize)],
    /// Declared numeric columns of a schemaless or KV collection. Empty for
    /// every other collection.
    pub declared_columns: &'a [nodedb_physical::physical_plan::DeclaredColumn],
    /// The collection's declared key column. `None` when rows key by the
    /// implicit `id` or `_rowid`.
    pub declared_key: Option<&'a str>,
    /// The top-level fields the full-text inverted index writes and reads.
    /// Empty when the collection declares no full-text index.
    pub text_fields: &'a nodedb_physical::physical_plan::TextFieldSet,
    /// The collection's catalog incarnation, which its CRDT document's Loro
    /// peer id derives from.
    pub incarnation: nodedb_types::Hlc,
    /// Content digest of the config, computed on the Control Plane.
    pub digest: u64,
    /// Every column `ALTER ... ADD COLUMN` added to a columnar, timeseries
    /// or spatial collection. Empty for every other collection.
    pub added_columns: &'a [nodedb_types::columnar::ColumnDef],
    /// Columns an open transaction added and has not committed. Stored on
    /// the config for that transaction's staged writes and reads, never
    /// adopted.
    pub pending: Option<&'a nodedb_physical::physical_plan::PendingColumns>,
}

impl CoreLoop {
    /// Register a document collection's secondary index configuration.
    ///
    /// Stores the `CollectionConfig` in `self.doc_configs` so that subsequent
    /// `PointPut` and `DocumentBatchInsert` operations extract and write secondary
    /// index entries automatically.
    pub(in crate::data::executor) fn execute_register_document_collection(
        &mut self,
        task: &ExecutionTask,
        params: RegisterDocumentCollectionParams<'_>,
    ) -> Response {
        let RegisterDocumentCollectionParams {
            tid,
            collection,
            indexes,
            crdt_enabled,
            storage_mode,
            enforcement,
            bitemporal,
            conflict_policy,
            timeseries,
            vector_primary,
            vector_fields,
            declared_columns,
            declared_key,
            text_fields,
            incarnation,
            digest,
            added_columns,
            pending,
        } = params;
        let mode_label = match storage_mode {
            nodedb_physical::physical_plan::StorageMode::Schemaless => "document_schemaless",
            nodedb_physical::physical_plan::StorageMode::Strict { .. } => "document_strict",
        };
        debug!(
            core = self.core_id,
            %collection,
            index_count = indexes.len(),
            crdt_enabled,
            storage_mode = mode_label,
            append_only = enforcement.append_only,
            hash_chain = enforcement.hash_chain,
            balanced = enforcement.balanced.is_some(),
            "register document collection"
        );

        // A violation names the collection the user wrote, never the
        // database-qualified key the plan carries.
        let user_collection = match nodedb_types::CollectionKey::from_qualified_str(
            task.request.database_id,
            collection,
        ) {
            Ok(key) => key.name(),
            Err(e) => return self.response_error(task, crate::Error::from(e)),
        };

        // The fields the wire form fixes map in the one place a config pin
        // decode maps them too.
        let wire = nodedb_physical::physical_plan::DocConfigWire {
            bitemporal,
            crdt_enabled,
            enforcement: enforcement.clone(),
            storage_mode: storage_mode.clone(),
            index_paths: indexes.to_vec(),
            declared_key: declared_key.map(str::to_string),
            vector_primary: vector_primary.cloned(),
            declared_columns: declared_columns.to_vec(),
            vector_fields: vector_fields.to_vec(),
        };
        let crate::data::executor::handlers::document::write::WireConfigFields {
            index_paths,
            crdt_enabled,
            storage_mode: registered_mode,
            enforcement: registered_enforcement,
            bitemporal,
            vector_primary,
            vector_fields,
            declared_columns,
            declared_key,
            type_guards,
            check_constraints,
        } = crate::data::executor::handlers::document::write::WireConfigFields::from_wire(
            wire,
            user_collection,
        );
        // Struct literal with every field named — never `..Default::default()`.
        // A `CollectionConfig` field left unassigned here would make the
        // attribute silently absent on every registered collection instead of
        // failing to compile.
        let config = crate::engine::document::store::CollectionConfig {
            name: collection.to_string(),
            index_paths,
            crdt_enabled,
            storage_mode: registered_mode,
            enforcement: registered_enforcement,
            bitemporal,
            conflict_policy: conflict_policy.map(str::to_string),
            timeseries: timeseries.map(|ts| Box::new(ts.clone())),
            vector_primary,
            vector_fields,
            declared_columns,
            declared_key,
            text_fields: text_fields.clone(),
            type_guards,
            check_constraints,
            incarnation,
            digest,
            added_columns: added_columns.to_vec(),
            pending: pending.cloned(),
        };

        // The analyzer and fuzzy default the collection's full-text records
        // name. Every tokenization of its text on this core reads them from
        // the inverted-index metadata, so they land before the config does.
        if let Err(e) = self.install_text_analysis(
            task.request.database_id,
            crate::types::TenantId::new(tid),
            collection,
            text_fields,
        ) {
            warn!(
                core = self.core_id,
                %collection,
                error = %e,
                "full-text analysis did not install on register"
            );
            return self.response_error(task, ErrorCode::from(e));
        }

        // Rehydrate the durable CRDT conflict-resolution policy (if any) into
        // this core's `PolicyRegistry`. Runs on every `Register` — live DDL
        // apply AND boot rehydration replay — so `ALTER COLLECTION ... SET ON
        // CONFLICT ...` survives a restart. A policy that does not apply
        // refuses the register before the collection config is installed.
        let mut replaced_policy = None;
        if let Some(policy_json) = conflict_policy {
            let applied = self
                .get_crdt_engine(task.request.database_id, crate::types::TenantId::new(tid))
                .and_then(|engine| {
                    let previous = engine.registered_collection_policy(collection);
                    engine.set_collection_policy(collection, policy_json)?;
                    Ok(previous)
                });
            match applied {
                Ok(previous) => replaced_policy = Some(previous),
                Err(e) => {
                    warn!(
                        core = self.core_id,
                        %collection,
                        error = %e,
                        "persisted conflict policy did not apply on register"
                    );
                    return self.response_error(task, ErrorCode::from(e));
                }
            }
        }

        let config_key = (
            task.request.database_id,
            crate::types::TenantId::new(tid),
            collection.to_string(),
        );
        let last_value_cache = timeseries.map(|schema| schema.last_value_cache);
        let previous_config = self.doc_configs.insert(config_key.clone(), config);

        if let Err(e) = self.adopt_empty_ready_indexes(
            task.request.database_id,
            tid,
            collection,
            incarnation,
            indexes,
        ) {
            warn!(
                core = self.core_id,
                %collection,
                error = %e,
                "empty ready indexes did not adopt on register"
            );
            self.undo_register(config_key, previous_config, replaced_policy);
            return self.response_error(task, ErrorCode::from(e));
        }

        // `SET LAST_VALUE_CACHE` travels on the registration: turning it on
        // builds the cache from the stored rows, turning it off drops it. A
        // refused register leaves the config and the policy it found.
        if let Some(enabled) = last_value_cache
            && let Err(e) = self.sync_last_value_cache(&config_key, enabled)
        {
            warn!(
                core = self.core_id,
                %collection,
                error = %e,
                "last-value cache did not build on register"
            );
            self.undo_register(config_key, previous_config, replaced_policy);
            return self.response_error(task, ErrorCode::from(e));
        }

        // A column `ALTER ... ADD COLUMN` added joins the live engine of a
        // columnar, spatial or timeseries collection, so a read or write
        // after the ALTER sees it. Each adopt checks before it changes
        // anything, so a refused one leaves the engines as they were.
        if !added_columns.is_empty()
            && let Err(e) = self.adopt_added_columns(&config_key, timeseries, added_columns)
        {
            warn!(
                core = self.core_id,
                %collection,
                error = %e,
                "added columns did not join the live engine on register"
            );
            self.undo_register(config_key, previous_config, replaced_policy);
            return self.response_error(task, ErrorCode::from(e));
        }

        // The tenant's CRDT engine derives the collection's Loro peer id from
        // its incarnation. An engine created later reads it from `doc_configs`
        // (`get_crdt_engine`).
        if self
            .crdt_engines
            .contains_key(&(task.request.database_id, crate::types::TenantId::new(tid)))
        {
            let bound = self
                .get_crdt_engine(task.request.database_id, crate::types::TenantId::new(tid))
                .and_then(|engine| engine.bind_incarnation(collection, incarnation));
            if let Err(e) = bound {
                self.undo_register(config_key, previous_config, replaced_policy);
                return self.response_error(task, ErrorCode::from(e));
            }
        }

        // A column `ALTER ... DROP COLUMN` removed frees its spatial index
        // and the SRID the index holds.
        if let Err(e) = self.free_dropped_spatial_columns(&config_key) {
            self.undo_register(config_key, previous_config, replaced_policy);
            return self.response_error(task, ErrorCode::from(e));
        }

        self.response_ok(task)
    }

    /// Put back what a refused register replaced. A `None` config removes the
    /// config the register installed. `replaced_policy` is `Some` when the
    /// register set a policy, and holds the policy it replaced.
    fn undo_register(
        &mut self,
        key: (crate::types::DatabaseId, crate::types::TenantId, String),
        previous_config: Option<crate::engine::document::store::CollectionConfig>,
        replaced_policy: Option<Option<nodedb_crdt::policy::CollectionPolicy>>,
    ) {
        // The register reached the engine to set the policy, so it exists.
        if let Some(previous) = replaced_policy
            && let Some(engine) = self.crdt_engines.get_mut(&(key.0, key.1))
        {
            engine.restore_collection_policy(&key.2, previous);
        }
        match previous_config {
            Some(config) => {
                self.doc_configs.insert(key, config);
            }
            None => {
                self.doc_configs.remove(&key);
            }
        }
    }
}

#[cfg(test)]
#[path = "register_tests.rs"]
mod tests;
