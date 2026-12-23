// SPDX-License-Identifier: BUSL-1.1

//! `CoreLoop` constructors: `open` and `open_with_array_catalog`.

use std::collections::HashMap;
use std::sync::Arc;

use crate::control::array_catalog::ArrayCatalogHandle;
use crate::data::io::IoMetrics;
use crate::engine::array::{ArrayEngine, ArrayEngineConfig};
use crate::engine::graph::edge_store::EdgeStore;
use crate::engine::sparse::btree::SparseEngine;
use crate::engine::sparse::doc_cache::DocCache;
use crate::engine::sparse::inverted::InvertedIndex;
use crate::types::Lsn;

use super::open_params::CoreOpenParams;
use super::priority_queues::PriorityQueues;
use super::state::CoreLoop;

impl CoreLoop {
    /// Create a core loop with its SPSC channel endpoints and engine storage.
    pub fn open(params: CoreOpenParams<'_>) -> crate::Result<Self> {
        Self::open_with_array_catalog(
            params,
            crate::control::array_catalog::ArrayCatalog::handle(),
        )
    }

    /// Variant that accepts a pre-built [`ArrayCatalogHandle`]. The
    /// server bootstrap loads the catalog from disk once and passes the
    /// same handle into every core so Data-Plane dispatch and
    /// Control-Plane DDL share one registry.
    pub fn open_with_array_catalog(
        params: CoreOpenParams<'_>,
        array_catalog: ArrayCatalogHandle,
    ) -> crate::Result<Self> {
        let CoreOpenParams {
            core_id,
            request_rx,
            response_tx,
            data_dir,
            wal_source,
            hlc,
            governor,
        } = params;
        // Spill files are never durable state: every spill directory this
        // core left behind goes before the core serves a request.
        crate::data::executor::handlers::spill::cleanup::sweep_core_spill_dirs(data_dir, core_id)?;

        let sparse_path =
            crate::data::executor::snapshot::layout::sparse_store_path(data_dir, core_id);
        let sparse = SparseEngine::open(&sparse_path)?;

        let graph_path =
            crate::data::executor::snapshot::layout::graph_store_path(data_dir, core_id);
        let edge_store = EdgeStore::open(&graph_path)?;
        let csr = crate::engine::graph::csr::rebuild::rebuild_sharded_from_store(
            &edge_store,
            Arc::clone(&governor),
        )?;

        // Inverted index shares the sparse engine's redb database.
        let inverted = InvertedIndex::open(sparse.db().clone(), Arc::clone(&governor))?;

        // Column statistics store shares the sparse engine's redb database.
        let stats_store = crate::engine::sparse::stats::StatsStore::open(sparse.db().clone())?;

        // Rehydrate the per-collection hash-chain heads written by previous
        // runs. Without this every restart restarts every chain at
        // `GENESIS_HASH`, so `VERIFY_HASH_CHAIN` breaks at the first row
        // inserted after a restart and blames an untampered row.
        //
        // This reads the persisted heads and never rescans the collections:
        // `VERIFY_HASH_CHAIN` compares the last row against the head, so a head
        // rebuilt from the rows cannot detect rows removed from the end.
        let chain_hashes = sparse.load_chain_heads()?;

        // The index paths every write maintains, as the last build or purge
        // this core committed left them.
        let maintained_indexes =
            super::maintained_indexes::MaintainedIndexes::load(sparse.load_maintained_indexes()?)?;

        let array_root = crate::data::executor::snapshot::layout::array_root(data_dir, core_id);
        let array_engine = ArrayEngine::new(ArrayEngineConfig::new(array_root)).map_err(|e| {
            crate::Error::Internal {
                detail: format!("open array engine: {e}"),
            }
        })?;

        // The KV engine stamps its row versions from the core's clock and
        // charges its resident bytes to the governor's KV budget.
        let mut kv_engine = crate::engine::kv::KvEngine::from_tuning(
            crate::engine::kv::current_ms(),
            &nodedb_types::config::tuning::KvTuning::default(),
        );
        kv_engine.attach_clock(Arc::clone(&hlc));
        kv_engine.attach_governor(Arc::clone(&governor));

        Ok(Self {
            core_id,
            // A core opened without a node fires only actions armed for every
            // node. The server bootstrap scopes it with `set_fail_scope`.
            fail_scope: nodedb_types::fail_point::FailScope::Any,
            request_rx,
            response_tx,
            task_queue: PriorityQueues::new(),
            drain_cycle: 0,
            io_metrics: Arc::new(IoMetrics::new()),
            watermark: Lsn::ZERO,
            sparse,
            crdt_engines: HashMap::new(),
            vector_collections: HashMap::new(),
            vector_builds: super::vector_build_queue::VectorBuildQueue::spawn(core_id),
            vector_params: HashMap::new(),
            declared_dims: HashMap::new(),
            edge_store,
            hlc,
            csr,
            historical_csr: crate::engine::graph::csr::HistoricalCsrCache::default(),
            inverted,
            data_dir: data_dir.to_path_buf(),
            paused_vshards: std::collections::HashSet::new(),
            deleted_nodes: HashMap::new(),
            idempotency: super::idempotency::IdempotencyCache::default(),
            sync_hwm: HashMap::new(),
            producer_epoch_floor: HashMap::new(),
            stats_store,
            aggregate_cache: HashMap::new(),
            maintenance: super::maintenance_state::MaintenanceState::new(),
            index_configs: HashMap::new(),
            sparse_vector_indexes: HashMap::new(),
            doc_cache: DocCache::new(
                nodedb_types::config::tuning::QueryTuning::default().doc_cache_entries,
            ),
            columnar_memtables: HashMap::new(),
            columnar_memtable_mem: HashMap::new(),
            document_history_mem: HashMap::new(),
            columnar_engines: HashMap::new(),
            columnar_flushed_segments: HashMap::new(),
            columnar_flushed_surrogates: HashMap::new(),
            ts_replay: super::ts_replay_state::TsReplayState::default(),
            last_ts_ingest: None,
            array_retention_floors: HashMap::new(),
            ts_last_value_caches: HashMap::new(),
            ts_series_catalogs: HashMap::new(),
            ts_registries: HashMap::new(),
            ts_newest_truncate: HashMap::new(),
            continuous_agg_mgr:
                crate::engine::timeseries::continuous_agg::ContinuousAggregateManager::new(),
            checkpoint_coordinator: crate::storage::checkpoint::CheckpointCoordinator::new(
                crate::storage::checkpoint::CheckpointConfig::default(),
            ),
            spatial_indexes: std::collections::HashMap::new(),
            spatial_doc_map: std::collections::HashMap::new(),
            vector_doc_map: std::collections::HashMap::new(),
            doc_configs: hashbrown::HashMap::new(),
            maintained_indexes,
            chain: super::hash_chain_state::HashChainState::new(chain_hashes),
            query_tuning: nodedb_types::config::tuning::QueryTuning::default(),
            graph_tuning: nodedb_types::config::tuning::GraphTuning::default(),
            ts_tuning: nodedb_types::config::tuning::TimeseriesToning::default(),
            vector_tuning: nodedb_types::config::tuning::VectorTuning::default(),
            kv_engine,
            // A fresh core has restored nothing and flushed nothing, so every
            // engine is durable through nothing and no replay floor is set —
            // see `CheckpointFloors::new` for what each zero costs and why.
            floors: crate::data::executor::core_loop::checkpoint_floors::CheckpointFloors::new(),
            array_engine,
            array_catalog,
            crs_set: Arc::new(nodedb_crs::CustomCrsSet::new()),
            crs_digest: super::crs_context::crs_set_digest(
                &nodedb_crs::CustomCrsSet::new(),
                core_id,
            ),
            uring_reader: std::cell::RefCell::new(crate::data::io::uring_reader::UringReader::new()),
            segment_keks: crate::data::executor::core_loop::SegmentKeks {
                vector_checkpoint_kek: None,
                spatial_checkpoint_kek: None,
                columnar_segment_kek: None,
                array_segment_kek: None,
                ts_segment_kek: None,
            },
            governor,
            throttle: super::pressure::SpscThrottle::new(),
            collection_arena_registry: None,
            metrics: None,
            spill_quota: Arc::new(
                crate::data::executor::handlers::spill::SpillQuotaTracker::new(0, None),
            ),
            active_tenant: None,
            wal_source,
            events: super::event_outlet::EventOutlet::new(),
            quiesce: None,
            quarantine_registry: None,
            epoch_system_ms: None,
            txn_overlays: HashMap::new(),
            graph_txn_overlays: HashMap::new(),
            array_txn_overlays: HashMap::new(),
            txn_savepoints: HashMap::new(),
            resolve_cursors: Default::default(),
            staged_sources: HashMap::new(),
            classify_cursors: HashMap::new(),
            txn_created_columnar_engines: HashMap::new(),
            ts_resolve_holds: HashMap::new(),
            record_stamps: super::write_note::RecordStamps::default(),
            newest_ordinals: super::newest_ordinals::NewestOrdinals::default(),
            calvin: super::calvin_state::CalvinCoreState::new(),
            apply_scope: super::apply_scope::ApplyScope::default(),
            redo_apply:
                crate::data::executor::handlers::transaction::redo_apply::RedoApplyState::new(),
            fail_stop: super::fail_stop::CoreFailStop::default(),
            write_set_journal: super::write_set_journal::WriteSetJournalState::default(),
            install_fence: None,
            run_mode: super::run_mode::RunMode::default(),
            replaying_wal: false,
        })
    }
}
