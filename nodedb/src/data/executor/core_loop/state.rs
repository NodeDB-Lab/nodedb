// SPDX-License-Identifier: BUSL-1.1

//! `CoreLoop` struct definition — all fields for the per-core Data Plane loop.

use std::collections::HashMap;
use std::sync::Arc;

use nodedb_bridge::buffer::{Consumer, Producer};

use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
use crate::control::array_catalog::ArrayCatalogHandle;
use crate::data::executor::spatial_key::SpatialIndexKey;
use crate::data::io::IoMetrics;
use crate::engine::array::ArrayEngine;
use crate::engine::crdt::tenant_state::TenantCrdtEngine;
use crate::engine::graph::edge_store::EdgeStore;
use crate::engine::sparse::btree::SparseEngine;
use crate::engine::sparse::doc_cache::DocCache;
use crate::engine::sparse::inverted::InvertedIndex;
use crate::engine::vector::collection::VectorCollection;
use crate::engine::vector::sparse::SparseInvertedIndex;
use crate::types::{Lsn, TenantId};
use nodedb_columnar::mutation::snapshot::FlushedSurrogateTable;
use nodedb_graph::ShardedCsrIndex;
use nodedb_types::{DatabaseId, OrdinalClock};

use super::checkpoint_floors::CheckpointFloors;
use super::priority_queues::PriorityQueues;
use super::state_types::{
    AggregateCache, ArrayTxnOverlays, ColumnarMemtables, DeletedNodes, DocConfigs,
    GraphTxnOverlays, TsLastValueCaches, TsRegistries, TxnOverlays, TxnSavepointsMap, VectorDocMap,
};

/// Per-core event loop for the Data Plane.
///
/// Each CPU core runs one `CoreLoop`. It owns:
/// - SPSC consumer for incoming requests from the Control Plane
/// - SPSC producer for outgoing responses to the Control Plane
/// - Per-core `SparseEngine` (redb) for point lookups and range scans
/// - Per-tenant `TenantCrdtEngine` instances (lazy-initialized) + task queue
///
/// This type is intentionally `!Send` — pinned to a single core.
pub struct CoreLoop {
    pub(in crate::data::executor) core_id: usize,
    /// The node this core runs on: the scope its fail points evaluate in.
    pub(in crate::data::executor) fail_scope: nodedb_types::fail_point::FailScope,
    /// SPSC channel: receives requests from Control Plane.
    pub(in crate::data::executor) request_rx: Consumer<BridgeRequest>,

    /// SPSC channel: sends responses to Control Plane.
    pub(crate) response_tx: Producer<BridgeResponse>,

    /// Three-tier priority task queue (Critical / High / Low).
    ///
    /// Drain budget per 14-slot cycle: 8 Critical : 4 High : 2 Low.
    /// Empty tiers donate unused slots to the next lower tier.
    pub(crate) task_queue: PriorityQueues,

    /// Position within the current 14-slot drain cycle.
    /// Passed by mutable reference to `PriorityQueues::pop_next` so the
    /// ratio is maintained across multiple calls inside a single `tick()`.
    pub(crate) drain_cycle: usize,

    /// Per-priority IO queue-depth and wait-latency metrics.
    ///
    /// Shared via `Arc` with the Control Plane Prometheus handler so the
    /// HTTP endpoint can read live values without crossing the plane boundary
    /// through `SystemMetrics`.
    pub(crate) io_metrics: Arc<IoMetrics>,

    /// Current watermark LSN for this core's shard data.
    pub(crate) watermark: Lsn,

    /// What this core is durable through OUTSIDE the WAL, per engine, plus the
    /// boot-restored replay floors. Grouped in `checkpoint_floors.rs` — every
    /// field there obeys the same rule, and the LSN this core reports to the
    /// checkpoint manager is a fold over them.
    pub(in crate::data::executor) floors: CheckpointFloors,

    /// redb-backed sparse/metadata engine for this core.
    pub(crate) sparse: SparseEngine,

    /// Per-tenant CRDT engines, lazily initialized on first access.
    pub(in crate::data::executor) crdt_engines: HashMap<(DatabaseId, TenantId), TenantCrdtEngine>,

    /// Per-collection vector collections, lazily initialized on first insert.
    /// Key: `(DatabaseId, TenantId, collection_key)` where `collection_key` is
    /// `collection` or `"{collection}:{field_name}"` for named fields.
    pub(in crate::data::executor) vector_collections:
        HashMap<(DatabaseId, TenantId, String), VectorCollection>,

    /// This core's HNSW builder thread, its bounded queues and the backlog
    /// of builds waiting for room.
    pub(in crate::data::executor) vector_builds: super::vector_build_queue::VectorBuildQueue,

    /// Per-collection HNSW parameters set via DDL. If a collection has no
    /// entry here, `HnswParams::default()` is used on first insert.
    /// Key: `(DatabaseId, TenantId, collection_key)` — same shape as `vector_collections`.
    pub(in crate::data::executor) vector_params:
        HashMap<(DatabaseId, TenantId, String), crate::engine::vector::hnsw::HnswParams>,

    /// Vector dimension declared by `CREATE VECTOR INDEX ... DIM <n>`, per
    /// index. Every vector written to the field is checked against it, so a
    /// pipeline emitting the wrong embedding width is rejected at the write
    /// rather than discovered as poor search results. Absent = the index
    /// declared no DIM, and it adopts the width of the first vector it sees.
    /// Key: `(DatabaseId, TenantId, collection_key)` — same shape as `vector_params`.
    pub(in crate::data::executor) declared_dims: HashMap<(DatabaseId, TenantId, String), usize>,

    /// redb-backed graph edge storage for this core.
    pub(in crate::data::executor) edge_store: EdgeStore,

    /// Strictly-monotonic ordinal clock for every bitemporal system-time
    /// key: edge, document and columnar versions alike. Shared across all
    /// Data Plane cores, so version keys are globally ordered even under
    /// concurrent multi-core writes.
    pub(in crate::data::executor) hlc: Arc<OrdinalClock>,

    /// Live CSR, one `CsrIndex` per `(database, tenant)`, rebuilt from `edge_store` on startup.
    pub(in crate::data::executor) csr: ShardedCsrIndex,
    /// CSRs of one collection at one bitemporal cut, for `AS OF` graph reads.
    pub(in crate::data::executor) historical_csr: crate::engine::graph::csr::HistoricalCsrCache,

    /// Full-text inverted index (BM25), shares redb with sparse engine.
    pub(in crate::data::executor) inverted: InvertedIndex,

    /// Per-collection spatial R-tree indexes, keyed by
    /// (DatabaseId, TenantId, collection, field).
    /// Lazily initialized when a spatial query or geometry insert first targets a field.
    pub(in crate::data::executor) spatial_indexes:
        std::collections::HashMap<SpatialIndexKey, crate::engine::spatial::RTree>,

    /// Reverse map from R-tree entry ID → document ID,
    /// keyed by (DatabaseId, TenantId, collection, field, entry_id).
    pub(in crate::data::executor) spatial_doc_map:
        std::collections::HashMap<(DatabaseId, TenantId, String, String, u64), String>,

    /// Reverse map from an indexed document to the HNSW vector ID it produced,
    /// keyed by (DatabaseId, TenantId, collection, field, storage key). The
    /// storage key matches the key `apply_point_put` indexes the row under.
    /// Populated on every vector index insert; consulted by
    /// `apply_point_delete` to soft-delete the orphaned vector when its owning
    /// document is removed.
    pub(in crate::data::executor) vector_doc_map: VectorDocMap,

    /// Base data directory for this core (used for sort spill temp files).
    pub(in crate::data::executor) data_dir: std::path::PathBuf,

    /// vShards that are paused for write operations (during Phase 3 migration cutover).
    pub(in crate::data::executor) paused_vshards: std::collections::HashSet<crate::types::VShardId>,

    /// Nodes whose rows a delete removed, keyed per `(database, tenant)`,
    /// then by collection. Used for edge referential integrity — an
    /// `EdgePut` of the same collection to a deleted node is rejected with
    /// `RejectedDanglingEdge`. Cleared periodically or on compaction.
    /// Entries are raw user-visible node names, structurally
    /// tenant-partitioned like every graph concern.
    pub(in crate::data::executor) deleted_nodes: DeletedNodes,

    /// Whether each recent idempotency key succeeded.
    pub(in crate::data::executor) idempotency: super::idempotency::IdempotencyCache,

    /// Per-stream sync high-watermark: the last `seq` durably applied for each
    /// `(producer_id, stream_id)` pair. Populated from WAL replay on startup;
    /// advanced by `sync_commit` after WAL durability. Never shared — this map
    /// lives exclusively on the owning core.
    pub(in crate::data::executor) sync_hwm:
        HashMap<(u64 /* producer_id */, u64 /* stream_id */), u64 /* last applied seq */>,

    /// Per-producer epoch floor: the highest epoch seen for each `producer_id`.
    /// When a newer epoch arrives the floor is advanced immediately (monotonic
    /// and also persisted in the registry/WAL). Frames carrying an older epoch
    /// are fenced without state change.
    pub(in crate::data::executor) producer_epoch_floor:
        HashMap<u64 /* producer_id */, u64 /* highest epoch seen */>,

    /// Column statistics store for CBO. Shares redb with sparse engine.
    /// Updated incrementally on PointPut. Read by DataFusion optimizer.
    pub(in crate::data::executor) stats_store: crate::engine::sparse::stats::StatsStore,

    /// Incremental aggregate cache: maps `(tenant, rest)` →
    /// partial aggregate state. Updated on writes (PointPut increments counts/sums),
    /// cleared on schema change. Turns O(N) full-scan aggregates into O(1) cache
    /// lookups for repeated dashboard/analytics queries.
    ///
    /// Key: `(TenantId, "{collection}\0{group_by_fields}\0{agg_ops}")`.
    /// Value: cached result rows as JSON, stamped with the KV write epoch the
    /// collection was at when computed — see
    /// `handlers::aggregate::AggregateCacheEntry`. Document/columnar writes
    /// still evict explicitly via `invalidate_aggregate_cache_for_collection`;
    /// KV writes are caught by the epoch stamp instead, since a KV write has
    /// no equivalent per-write invalidation call site.
    pub(in crate::data::executor) aggregate_cache: AggregateCache,

    /// Per-collection full index config (includes index_type, PQ params, IVF params).
    /// Stored alongside vector_params for collections that use non-default index types.
    /// Key: `(DatabaseId, TenantId, collection_key)` — same shape as `vector_collections`.
    pub(in crate::data::executor) index_configs:
        HashMap<(DatabaseId, TenantId, String), crate::engine::vector::index_config::IndexConfig>,

    /// Per-collection sparse vector inverted indexes, keyed by
    /// (DatabaseId, TenantId, collection, field).
    /// The field is `"_sparse"` when no named field is specified.
    pub(in crate::data::executor) sparse_vector_indexes:
        HashMap<(DatabaseId, TenantId, String, String), SparseInvertedIndex>,

    /// Per-core LRU document cache for O(1) hot-key point lookups.
    /// Invalidated write-through on PointPut/Delete/Update.
    pub(in crate::data::executor) doc_cache: DocCache,

    /// Per-collection columnar timeseries memtables (!Send, per-core owned).
    /// Key: (DatabaseId, TenantId, collection).
    pub(in crate::data::executor) columnar_memtables: ColumnarMemtables,

    /// Live engine-memory reservation for each columnar timeseries memtable's resident footprint.
    /// Recharged via `recharge_ts_memtable_budget` after every ingest (so the Timeseries budget
    /// tracks the memtable's actual `memory_bytes()`) and dropped when `flush_ts_collection` drains
    /// the memtable — so the flush release balances the reservation instead of releasing bytes
    /// that were never reserved.
    /// Key: (DatabaseId, TenantId, collection).
    pub(in crate::data::executor) columnar_memtable_mem:
        HashMap<(DatabaseId, TenantId, String), nodedb_mem::ReservationToken>,

    /// Live charge of each document engine's reclaimable versioned history
    /// per `(EngineId, DatabaseId, TenantId)`. Recharged via
    /// `recharge_document_history` after every document change.
    pub(in crate::data::executor) document_history_mem:
        HashMap<(nodedb_mem::EngineId, DatabaseId, TenantId), nodedb_mem::ReservationToken>,

    /// Per-collection columnar mutation engines for plain/spatial profiles.
    /// Uses `nodedb-columnar`'s `MutationEngine` with full INSERT/UPDATE/DELETE.
    /// Key: (DatabaseId, TenantId, collection).
    pub(in crate::data::executor) columnar_engines:
        HashMap<(DatabaseId, TenantId, String), nodedb_columnar::MutationEngine>,

    /// Flushed columnar segment bytes, keyed by (DatabaseId, TenantId, collection).
    /// Each entry is a list of encoded segment buffers produced by `SegmentWriter`.
    /// Kept in memory so `scan_columnar` can read rows that were drained from the
    /// active memtable during a flush (otherwise those rows would be lost until a
    /// real on-disk segment reader is wired up).
    pub(in crate::data::executor) columnar_flushed_segments:
        HashMap<(DatabaseId, TenantId, String), Vec<Vec<u8>>>,

    /// Cross-engine surrogates for flushed plain-columnar segments, held in
    /// lockstep with `columnar_flushed_segments`: outer Vec index == segment
    /// Vec index (so segment_id == index + 1 holds identically); inner Vec is
    /// per-row, indexed by row position within the segment. `None` = a row
    /// flushed without a surrogate (test fixtures / pre-surrogate rows).
    /// In-memory only, exactly like the segment bytes it annotates.
    pub(in crate::data::executor) columnar_flushed_surrogates:
        HashMap<(DatabaseId, TenantId, String), FlushedSurrogateTable>,

    /// Timeseries replay stamps and the restart replay's timeseries cursor.
    pub(in crate::data::executor) ts_replay: super::ts_replay_state::TsReplayState,

    /// Last time any timeseries ingest was processed on this core.
    /// Used by idle flush: if no ingest for 5 seconds, `maybe_run_maintenance`
    /// flushes all non-empty memtables to disk partitions.
    pub(in crate::data::executor) last_ts_ingest: Option<std::time::Instant>,

    /// Each array's newest audit-purge cutoff from the log. A compaction's window
    /// ends here, so it reads no local clock.
    pub(in crate::data::executor) array_retention_floors:
        HashMap<nodedb_array::types::ArrayId, i64>,

    /// Per-collection last-value caches for O(1) recent value lookup.
    /// Key: (DatabaseId, TenantId, collection).
    pub(in crate::data::executor) ts_last_value_caches: TsLastValueCaches,

    /// Per-collection series catalogs — the only source of `SeriesId`.
    ///
    /// The catalog resolves hash collisions, so two distinct `SeriesKey`s never
    /// share an ID. Every stored row carries its id in `_ts_series`, so the
    /// catalog is durable (`series.catalog`) and only grows: the id a key
    /// gets depends on every key held, so only a replicated drop or purge
    /// removes a catalog, and every replica gives every key the same id.
    /// Key: (DatabaseId, TenantId, collection).
    pub(in crate::data::executor) ts_series_catalogs:
        HashMap<(DatabaseId, TenantId, String), nodedb_types::timeseries::SeriesCatalog>,

    /// Per-collection timeseries partition registries for this core.
    /// Key: (DatabaseId, TenantId, collection).
    pub(in crate::data::executor) ts_registries: TsRegistries,

    /// The newest TRUNCATE ordinal this process applied, per timeseries
    /// collection. A truncate resets the collection's continuous aggregates,
    /// so a read below it cannot use them. Kept apart from the partition
    /// ends, which retention can remove. A transaction snapshot never
    /// outlives the process, so memory is enough.
    /// Key: (DatabaseId, TenantId, collection).
    pub(in crate::data::executor) ts_newest_truncate: HashMap<(DatabaseId, TenantId, String), i64>,

    /// Continuous aggregate manager for this core. Fires on memtable flush.
    pub(in crate::data::executor) continuous_agg_mgr:
        crate::engine::timeseries::continuous_agg::ContinuousAggregateManager,

    /// Schedules incremental dirty-page flushing across engines between
    /// coordinated checkpoints, so a checkpoint never has to flush an engine's
    /// entire backlog in one stall. It is scheduling pressure only and carries
    /// no LSN — what this core is durable through is answered solely by the
    /// `*_durable_lsn` fields below and the fold in `execute_checkpoint`.
    pub(in crate::data::executor) checkpoint_coordinator:
        crate::storage::checkpoint::CheckpointCoordinator,

    /// Per-collection document index configurations.
    /// Maps (DatabaseId, TenantId, collection) → CollectionConfig.
    /// Populated via RegisterDocumentCollection plans. A lookup by
    /// `DocConfigRef` borrows the collection name.
    pub(in crate::data::executor) doc_configs: DocConfigs,

    /// The document index paths this core maintains, per collection. Index
    /// maintenance and index reads follow it, never `doc_configs`.
    pub(in crate::data::executor) maintained_indexes: super::maintained_indexes::MaintainedIndexes,

    /// Chain heads and in-flight chain links of every HASH_CHAIN collection.
    pub(in crate::data::executor) chain: super::hash_chain_state::HashChainState,

    /// Query execution tuning parameters (sort run size, stream chunk size, etc.).
    /// Set at core spawn time from config; never changed at runtime.
    pub(in crate::data::executor) query_tuning: nodedb_types::config::tuning::QueryTuning,

    /// Graph engine tuning parameters (max_visited, max_depth, LCC thresholds).
    /// Set at core spawn time from config; never changed at runtime.
    pub(in crate::data::executor) graph_tuning: nodedb_types::config::tuning::GraphTuning,

    /// Timeseries engine tuning (memtable soft/hard budgets, tag cardinality
    /// ceiling). Set at core spawn time from config; never changed at runtime.
    /// Read when a collection's `ColumnarMemtable` is created and by the ingest
    /// path's record-boundary admission gate.
    pub(in crate::data::executor) ts_tuning: nodedb_types::config::tuning::TimeseriesToning,
    /// Vector engine tuning: the seal threshold new and restored collections
    /// take, and the PQ / IVF defaults an index declaration leaves out.
    pub(in crate::data::executor) vector_tuning: nodedb_types::config::tuning::VectorTuning,

    /// Per-core KV engine: hash tables + expiry wheel. `!Send`.
    pub(in crate::data::executor) kv_engine: crate::engine::kv::KvEngine,

    /// Per-core ND-array engine. Owns one LSM store per registered
    /// array (`open_array`). The Control Plane allocates WAL LSNs and
    /// the engine just stamps the supplied LSN into the memtable —
    /// see `ArrayEngine::{put_cells, delete_cells, flush}`.
    pub(in crate::data::executor) array_engine: ArrayEngine,

    /// Shared array catalog handle — the Control Plane's registered
    /// array metadata. The Data Plane consults this (read-only) when
    /// resolving array names to `ArrayId` + schema digests during
    /// dispatch.
    pub(in crate::data::executor) array_catalog: ArrayCatalogHandle,

    /// This core's copy of the user-defined CRS set, swapped by `MetaOp::SetCustomCrsSet`.
    pub(in crate::data::executor) crs_set: Arc<nodedb_crs::CustomCrsSet>,
    /// The content digest of `crs_set`, as a CRS pin of it carries.
    pub(in crate::data::executor) crs_digest: u64,

    /// Per-core io_uring reader for batched columnar segment reads.
    /// `None` if io_uring is not available. `RefCell`: `&self` scans borrow it.
    pub(in crate::data::executor) uring_reader:
        std::cell::RefCell<Option<crate::data::io::uring_reader::UringReader>>,

    /// Per-engine segment/checkpoint at-rest encryption keys.
    pub(in crate::data::executor) segment_keks: super::SegmentKeks,

    /// Memory governor for per-engine budget enforcement.
    pub(in crate::data::executor) governor: Arc<nodedb_mem::MemoryGovernor>,

    /// Request intake level for this tick, folded from engine memory
    /// pressure and response-ring utilization. Drain depth and the suspend
    /// decision both read off it.
    pub(crate) throttle: super::pressure::SpscThrottle,

    /// Per-collection jemalloc arena registry.
    ///
    /// Shared with the Control Plane for stats queries. Vector-primary
    /// collections request a dedicated arena via `get_or_create`; other
    /// collections use the per-core arena from `nodedb_mem::arena`.
    /// `None` until wired by the server bootstrap or test harness.
    pub(in crate::data::executor) collection_arena_registry:
        Option<std::sync::Arc<nodedb_mem::CollectionArenaRegistry>>,

    /// Shared system metrics — Arc is safe for `!Send` since all fields are atomic.
    pub(in crate::data::executor) metrics: Option<Arc<crate::control::metrics::SystemMetrics>>,

    /// Per-tenant execution spill quota tracker (`Arc` of lock-free atomics).
    pub(in crate::data::executor) spill_quota:
        Arc<crate::data::executor::handlers::spill::SpillQuotaTracker>,

    /// Active tenant of the task currently executing on this core.
    pub(in crate::data::executor) active_tenant: Option<TenantId>,

    /// The node's WAL directory and key ring. A committed chunked redo's
    /// install reads its stream back through it.
    pub(in crate::data::executor) wal_source: crate::wal::WalReadSource,

    /// The event bus producer, its sequence, and the collections it emits for.
    pub(in crate::data::executor) events: super::event_outlet::EventOutlet,

    /// Shared collection-scoped scan-quiesce registry.
    ///
    /// When set, every scan handler on this core calls `quiesce.try_start_scan(tenant, collection)`
    /// at entry and holds the resulting `ScanGuard` across the row stream. A concurrent
    /// `PurgeCollection` post-apply flow calls `begin_drain` + `wait_until_drained` on the same
    /// registry, so the unlink pass only runs once every in-flight scan has released.
    ///
    /// `None` in test / no-cluster bringup: scans skip the gate. Boot wires the shared registry
    /// via `set_quiesce` after `SharedState::open`.
    pub(in crate::data::executor) quiesce:
        Option<std::sync::Arc<crate::bridge::quiesce::CollectionQuiesce>>,

    /// Shared quarantine registry for corrupt segments.
    ///
    /// `Arc` is `Send + Sync` so it is safe to hold on a `!Send` core.
    /// `None` until wired by the server bootstrap via `set_quarantine_registry`.
    pub(in crate::data::executor) quarantine_registry:
        Option<std::sync::Arc<crate::storage::quarantine::QuarantineRegistry>>,

    /// Compaction pacing, the maintenance CPU budget, and index rebuilds.
    pub(in crate::data::executor) maintenance: super::maintenance_state::MaintenanceState,

    /// Ambient deterministic timestamp for the current Calvin epoch.
    ///
    /// Set to `Some(ms)` by `execute_calvin_execute_static`, `execute_calvin_execute_active` and
    /// `execute_calvin_resolve` while they stage or resolve a transaction's plans, and by
    /// `install_calvin_redo` while it renders the reply, then restored immediately after. Engine
    /// handlers that need "current time" (KV TTL expire_at, timeseries system_ms) call
    /// `self.epoch_system_ms.unwrap_or_else(<wall_clock_read>)` so that single-shard (non-Calvin)
    /// paths read the wall clock. A bitemporal document or columnar stamp reads
    /// `apply_scope.calvin_txn_ordinal` instead (see `bitemporal_time.rs`). `CoreLoop` is
    /// `!Send` and single-threaded, and staging never recurses into another Calvin execute.
    pub(in crate::data::executor) epoch_system_ms: Option<i64>,

    /// Per-transaction staging overlay of each in-flight transaction on this core. Populated by
    /// `MetaOp::StageWrite`, released by `MetaOp::DropTxnOverlay`.
    pub(in crate::data::executor) txn_overlays: TxnOverlays,
    /// Parallel to `txn_overlays`, for GRAPH writes (edge identity is a
    /// string tuple, not a surrogate -- see `GraphTxnOverlay`). Same lifecycle.
    pub(in crate::data::executor) graph_txn_overlays: GraphTxnOverlays,
    /// Parallel to `txn_overlays`, for ARRAY writes (cell identity is a
    /// coordinate tuple, not a surrogate -- see `ArrayTxnOverlay`). Same
    /// lifecycle.
    pub(in crate::data::executor) array_txn_overlays: ArrayTxnOverlays,
    /// Savepoint records of each transaction's overlays on this core. Same
    /// lifecycle as the overlays.
    pub(in crate::data::executor) txn_savepoints: TxnSavepointsMap,
    /// The open resolve cursor of each committing transaction on this core.
    pub(in crate::data::executor) resolve_cursors:
        crate::data::executor::handlers::transaction::resolve::ResolveCursors,
    /// Staged source relations buffered/spilled per `(TxnId, stage_id)`.
    pub(in crate::data::executor) staged_sources: HashMap<
        (crate::types::TxnId, u64),
        crate::data::executor::handlers::staged_source::StagedSource,
    >,
    /// Open `ClassifyStagedWrite` cursors per `(TxnId, stage_id)`.
    pub(in crate::data::executor) classify_cursors: HashMap<
        (crate::types::TxnId, u64),
        crate::data::executor::handlers::staged_source::ClassifyCursor,
    >,
    /// Columnar engines THIS txn newly created while staging; `DropTxnOverlay`
    /// drops still-empty entries (rollback) and leaves filled ones (commit).
    pub(in crate::data::executor) txn_created_columnar_engines: HashMap<
        crate::types::TxnId,
        HashMap<(DatabaseId, TenantId, String), nodedb_types::columnar::ColumnarSchema>,
    >,

    /// Timeseries collections a staged transaction resolved an ingest into,
    /// with the transactions that hold each. From its resolve until its
    /// overlay drops, a transaction's install must find the schema its rows
    /// were resolved against, so an autocommit ingest that can refuse into
    /// a held collection refuses and resolves again.
    pub(in crate::data::executor) ts_resolve_holds:
        HashMap<(DatabaseId, TenantId, String), std::collections::HashSet<crate::types::TxnId>>,

    /// The stamps of the WAL records the replay arms apply: every record
    /// during restart replay, the installed record during a committed redo
    /// install.
    pub(in crate::data::executor) record_stamps: super::write_note::RecordStamps,
    /// The newest system-time ordinal each collection slice and vShard
    /// holds, cached from storage. Transaction commits validate against it.
    pub(in crate::data::executor) newest_ordinals: super::newest_ordinals::NewestOrdinals,

    /// The version keys the current record's apply forces.
    pub(in crate::data::executor) apply_scope: super::apply_scope::ApplyScope,

    /// Staged Calvin transactions, the writes waiting on them, and the
    /// executing transaction's leader flag.
    pub(in crate::data::executor) calvin: super::calvin_state::CalvinCoreState,

    /// Core count and per-record scratch of the committed-redo apply.
    pub(in crate::data::executor) redo_apply:
        crate::data::executor::handlers::transaction::redo_apply::RedoApplyState,
    /// Set once this core's state is unknown. It then refuses every request.
    pub(in crate::data::executor) fail_stop: super::fail_stop::CoreFailStop,
    /// Record groups of queued journalled writes, and their held events.
    pub(in crate::data::executor) write_set_journal: super::write_set_journal::WriteSetJournalState,
    /// The keys an install holds and the tasks waiting for them. `None`
    /// while no install holds any.
    pub(in crate::data::executor) install_fence: Option<super::install_fence::InstallFence>,
    /// True while executing `QueryOp::UnbudgetedScan` for coordinator-spilled inputs.
    pub(in crate::data::executor) unbudgeted_scan: bool,
    /// True while `replay_all_wal` is replaying WAL records at startup/restart.
    pub(in crate::data::executor) replaying_wal: bool,
}
