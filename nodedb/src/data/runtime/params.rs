// SPDX-License-Identifier: BUSL-1.1

//! Everything one Data Plane core needs to open, recover, and start serving.

use std::path::Path;
use std::sync::Arc;

use nodedb_bridge::buffer::{Consumer, Producer};

use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};

use super::config::CoreCompactionConfig;

/// Parameters for [`spawn_core`](super::spawn_core).
pub struct SpawnCoreParams<'a> {
    pub core_id: usize,
    /// The node this core runs on. Its fail points evaluate in this node's
    /// scope.
    pub node_id: u64,
    pub request_rx: Consumer<BridgeRequest>,
    pub response_tx: Producer<BridgeResponse>,
    pub data_dir: &'a Path,
    /// The node's WAL directory and key ring. A committed chunked redo's
    /// install reads its stream back from the WAL through it.
    pub wal_source: crate::wal::WalReadSource,
    pub wal_records: Arc<[nodedb_wal::WalRecord]>,
    pub tombstones: nodedb_wal::TombstoneSet,
    /// The committed records boot settle judged never durable. Replay folds
    /// the ones this core owns.
    pub never_durable: Arc<crate::wal::NeverDurableRedos>,
    pub num_cores: usize,
    pub compaction_config: CoreCompactionConfig,
    pub system_metrics: Option<Arc<crate::control::metrics::SystemMetrics>>,
    pub event_producer: Option<crate::event::bus::EventProducer>,
    /// The node's outcome floor, read by the core's heartbeat.
    pub outcome_floor: Option<Arc<crate::bridge::dispatch::OutcomeFloor>>,
    /// The collections some Event Plane consumer reads, shared with the
    /// Control Plane registries that publish them.
    pub event_interest: Arc<crate::event::interest::EventInterest>,
    pub governor: Arc<nodedb_mem::MemoryGovernor>,
    pub quiesce: Option<Arc<crate::bridge::quiesce::CollectionQuiesce>>,
    pub hlc: Arc<nodedb_types::OrdinalClock>,
    pub array_catalog: crate::control::array_catalog::ArrayCatalogHandle,
    pub quarantine_registry: Arc<crate::storage::quarantine::QuarantineRegistry>,
    pub maintenance_budget: Arc<crate::control::maintenance::MaintenanceBudgetTracker>,
    pub spill_quota: Arc<crate::data::executor::handlers::spill::SpillQuotaTracker>,
    /// Catalog-sourced `doc_configs` seed, applied before `replay_all_wal`
    /// so strict (Binary Tuple) collections redo-replay through their real
    /// schema instead of falling through to the raw-MessagePack fallback.
    pub doc_config_seed: Arc<Vec<crate::data::executor::core_loop::DocConfigSeedEntry>>,
    /// Catalog-sourced schemas of soft-dropped collections, consulted during
    /// WAL replay only and cleared once replay finishes.
    pub dropped_doc_config_seed: Arc<Vec<crate::data::executor::core_loop::DocConfigSeedEntry>>,
    /// Catalog-sourced vector-index build parameters, applied before
    /// `replay_all_wal` (seed `vector_params` + `index_configs`) and again
    /// after it (rebuild the HNSW from the durable store), so vector search
    /// survives a hard crash that emptied the WAL.
    pub vector_index_param_seed: Arc<Vec<nodedb_types::StoredVectorIndexParams>>,
    /// Catalog-sourced schema for every columnar-family (`columnar` /
    /// `timeseries` / `spatial`) collection, applied before `replay_all_wal`
    /// so a fresh `MutationEngine` is pre-registered with its real schema
    /// instead of the WAL redo path inferring one from the first replayed
    /// row (which loses declared types like Geometry, Timestamp, Decimal).
    pub columnar_schema_seed: Arc<
        Vec<(
            crate::types::DatabaseId,
            crate::types::TenantId,
            String,
            nodedb_types::columnar::ColumnarSchema,
        )>,
    >,
    /// The catalog's user-defined CRS set, installed before `replay_all_wal`
    /// so replay and every later request resolve user-defined SRIDs.
    pub crs_set_seed: Arc<nodedb_crs::CustomCrsSet>,
    /// One-shot signal fired once this core finishes `replay_all_wal` (before
    /// it enters its event loop). Boot awaits every core's signal before
    /// opening the client gateway, so `/healthz` never reports ready while a
    /// core is still rebuilding its in-memory indexes (HNSW, etc.) from the
    /// WAL — which would otherwise let a just-restarted node serve half-rebuilt
    /// results. It carries the fold rows replay stored for the never-durable
    /// records, which boot journals, or the replay's error when replay
    /// failed, and is dropped without firing if the core panics during
    /// open/replay. Boot fails its readiness gate on either.
    // no-plane-separation: passive one-shot readiness Sender, fired once (`send(..)`, synchronous and runtime-free) at the end of WAL replay to signal Boot; no tokio runtime or tasks run in the Data Plane.
    pub replay_done: tokio::sync::oneshot::Sender<crate::Result<crate::wal::ReplayedCaptures>>,
}
