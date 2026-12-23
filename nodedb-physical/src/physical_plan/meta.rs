// SPDX-License-Identifier: Apache-2.0

//! Control plane meta-operations dispatched to the Data Plane.

use std::collections::BTreeMap;

use nodedb_types::calvin::{PassiveReadKey, VersionedReadEntry};
use nodedb_types::timeseries::continuous_agg::ContinuousAggregateDef;
use nodedb_types::{QualifiedCollection, TenantId, Value};

use super::document::CheckFacts;
pub use super::meta_calvin::{PassiveKey, PassiveReadKeyId};

/// Meta / maintenance physical operations.
#[derive(
    Debug,
    Clone,
    PartialEq,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub enum MetaOp {
    /// WAL append (write path).
    WalAppend { payload: Vec<u8> },

    /// Cancellation signal. Data Plane stops the target at next safe point.
    Cancel {
        target_request_id: nodedb_types::id::RequestId,
    },

    /// A transaction's plans as one batch. An embedded (Lite) engine executes
    /// the sub-plans atomically. An Origin core refuses it: a committed
    /// transaction installs there only through its redo record
    /// (`ApplyTransactionRedo`).
    ///
    /// `txn_id` identifies the committing session transaction whose staging
    /// overlay holds the resolve-time bitemporal stamps an install must reuse.
    /// `None` for callers with no session overlay to consult.
    TransactionBatch {
        plans: Vec<super::PhysicalPlan>,
        txn_id: Option<nodedb_types::id::TxnId>,
    },

    /// Create a snapshot: export all engine state for this core.
    CreateSnapshot,

    /// On-demand compaction.
    Compact,

    /// Checkpoint: flush all engine state to disk, report LSN.
    Checkpoint,

    /// Register a continuous aggregate definition on this core's manager.
    RegisterContinuousAggregate { def: ContinuousAggregateDef },

    /// Replace the state of every aggregate rooted at `root` with `image`, an
    /// encoded image whose buckets count every row this replica holds. Only
    /// the core that owns `root` acts on it.
    InstallAggregateImage { root: String, image: Vec<u8> },

    /// Remove a continuous aggregate from this core's manager.
    UnregisterContinuousAggregate { name: String },

    /// List the request tenant's continuous aggregates from this core's
    /// manager. Returns MessagePack-encoded `Vec<AggregateInfo>`.
    ListContinuousAggregates,

    /// Boot registered every continuous aggregate the catalog holds on this
    /// core. The core drops every persisted image entry of an aggregate
    /// that is not registered, and writes the images.
    ContinuousAggregatesRegistered,

    /// Wait until the refresh cut `refresh_id` of the named continuous
    /// aggregate is fully folded. `collection` is the aggregate's root
    /// source collection: the wait runs on the core that owns its vShard,
    /// where the cut applied. The core holds the request and answers it
    /// from its tick, so the fold runs under the per-tick budget while the
    /// core serves other requests. The request deadline bounds the wait.
    AwaitContinuousAggregateRefresh {
        collection: QualifiedCollection,
        name: String,
        refresh_id: u64,
    },

    /// Convert a collection's storage mode.
    ///
    /// Scans all documents in the collection and re-encodes them for the
    /// target type. Every replica runs it at one position of the collection's
    /// data-group log. The catalog update follows on the metadata log.
    ///
    /// `target_type`: "document_schemaless", "document_strict", "kv".
    /// `schema_json`: for "document_strict"/"kv", JSON-serialized column definitions.
    /// `source_storage_mode`: the collection's storage mode BEFORE this
    /// conversion, read from the catalog by the proposer. The plan carries
    /// it, so every replica decodes with the same mode.
    /// `target_storage_mode`: the mode the core's `doc_configs` takes in the
    /// same step as the rewrite, so a later entry of the log encodes with it.
    /// `generation`: one more than the catalog row's conversion generation.
    /// A core that applied this generation answers without a rewrite.
    /// `incarnation`: the collection incarnation the conversion rewrites.
    ConvertCollection {
        collection: QualifiedCollection,
        target_type: String,
        schema_json: String,
        source_storage_mode: super::document::StorageMode,
        target_storage_mode: super::document::StorageMode,
        generation: u64,
        incarnation: nodedb_types::Hlc,
    },

    /// Snapshot a tenant's data from the sparse engine.
    /// Returns serialized `(documents, indexes)` as JSON payload.
    CreateTenantSnapshot {
        tenant_id: u64,
        /// `Some(W)` asks the node that receives the plan to take a backup's
        /// consistent cut at watermark `W` before it snapshots: every write
        /// committed below `W` has its final outcome there first. The
        /// receiving Control Plane takes the cut and clears the field. The
        /// Data Plane never reads it.
        #[serde(default)]
        cut_watermark: Option<u64>,
        /// `Some` asks the receiving node to take the cut with barriers that
        /// capture the request's tenants, and to answer with the captures it
        /// parked instead of a snapshot. Requires `cut_watermark`. The Data
        /// Plane never reads it.
        #[serde(default)]
        cut_capture: Option<super::meta_snapshot::CutCaptureRequest>,
        /// Export every array cell version. Only a backup and a Raft group
        /// snapshot read them, so every other snapshot skips the export.
        #[serde(default)]
        arrays: bool,
    },

    /// Restore a tenant's data across all engines from a snapshot.
    /// `snapshot` is a MessagePack-serialized `TenantDataSnapshot`.
    ///
    /// `replace_mode` selects the collision policy for engines whose restore is
    /// otherwise fail-closed (columnar / vector / flushed-timeseries):
    /// - `false` (user RESTORE): refuse to overwrite keys already present.
    /// - `true` (Raft InstallSnapshot apply): OVERWRITE present keys, because a
    ///   Raft install must replace local state, not fail against it.
    RestoreTenantSnapshot {
        tenant_id: u64,
        snapshot: Vec<u8>,
        replace_mode: bool,
        /// Collections this core clears before it installs, pre-resolved by
        /// the Raft snapshot applier from the local catalog. Empty = no clear.
        #[serde(default)]
        collections_to_clear: Vec<super::meta_snapshot::SnapshotClearTarget>,
        /// The data group's vShards, whose records the install replaces: the
        /// array cells with the snapshot's `arrays`, and every graph edge
        /// with an endpoint home among them with the snapshot's edges. With
        /// it set, `collections_to_clear` keeps graph edges: an edge lives
        /// on its endpoints' vShards, not on its collection's home. Empty =
        /// no group install: no array replace, and collection clears take
        /// their edges too.
        #[serde(default)]
        group_vshards: Vec<u32>,
    },

    /// Remove this core's data of vShards this node no longer hosts, once
    /// their new owners serve them: the rows of every collection homed on
    /// them, the array cells routed to them, the label versions of the nodes
    /// they home, and every edge version with an endpoint home among them
    /// and none among `resident`. Collection definitions stay. The purge
    /// checkpoints every memory-only engine before it answers.
    ///
    /// Idempotent: a re-run after a partial purge or a restart removes what
    /// is left.
    PurgeDepartedVShards {
        /// The vShards that left this node.
        departed: Vec<u32>,
        /// Every vShard this node still hosts. An edge with an endpoint
        /// home among them stays.
        resident: Vec<u32>,
        /// Every collection homed on `departed`. Each core clears every one
        /// and reclaims the shared on-disk files of the ones it homes.
        collections: Vec<super::meta_snapshot::DepartedCollection>,
    },

    /// Purge a tenant's data on one data group's vShards.
    ///
    /// Deletes documents, indexes, vectors, graph edges, timeseries,
    /// KV entries, CRDT state, inverted index terms, and cache entries of
    /// each collection `vshards` homes, and of each edge and node label
    /// `vshards` homes. Every collection keeps its definition.
    /// Idempotent: safe to re-run after a crash.
    ///
    /// `collections` holds every collection of the tenant, by storage name.
    /// `vshards` holds the vShards of the group whose log carries the purge.
    /// Each array keeps its definition, and loses the cells `vshards` routes.
    PurgeTenant {
        tenant_id: u64,
        collections: Vec<String>,
        vshards: Vec<u32>,
    },

    /// Answer every collection this core stores rows of for the tenant, by
    /// storage name, as one msgpack array. A tenant purge reads it first: a
    /// store can hold a collection the catalog no longer names.
    ListTenantCollections { tenant_id: u64 },

    /// Purge a single collection across every engine on this core.
    ///
    /// Runs the per-collection equivalent of `PurgeTenant`: each
    /// engine (columnar, vector, FTS, spatial, document/strict/kv,
    /// graph, CRDT, timeseries) reclaims its L1 segment files,
    /// memtables, in-flight compactions, and snapshot references
    /// for this one collection, then a WAL `CollectionTombstoned`
    /// record is appended so replay after purge does not resurrect
    /// rows. The quiesce-drain primitive (see `bridge::quiesce`) is
    /// invoked first so in-flight scans complete before file unlink.
    ///
    /// `purge_lsn` is the metadata-raft commit LSN at which the
    /// `PurgeCollection` entry committed; used by the WAL tombstone
    /// filter and surfaced in the audit trail.
    ///
    /// Idempotent: re-running after partial completion picks up
    /// where the previous run left off.
    UnregisterCollection {
        tenant_id: u64,
        name: String,
        purge_lsn: u64,
        /// Whether this core must reclaim the collection's shared on-disk L1
        /// checkpoint/partition files. Those paths are keyed by
        /// `(database, tenant, collection)` — not by core — so the Control
        /// Plane sets this `true` for exactly one core (the collection's
        /// homing vshard) in the all-cores fan-out. Every core still evicts
        /// its own per-core in-memory state; only the shared-path unlink /
        /// `remove_dir_all` is single-cored, so concurrent cores cannot race
        /// on the same tree.
        reclaim_l1_files: bool,
    },

    /// Reclaim every local Data Plane resource for a single
    /// materialized view. Mirrors `UnregisterCollection` one level
    /// up: an MV has its own columnar segment files (populated by the
    /// CDC refresh loop) that outlive the MV's catalog row when the
    /// MV is dropped, unless reclaim runs on every follower. Drops
    /// the MV's in-memory refresh state + unlinks its segment files.
    ///
    /// Idempotent: missing in-memory state is a no-op; missing files
    /// are a no-op. Runs on every node.
    UnregisterMaterializedView { tenant_id: u64, name: String },

    /// Estimate the on-core data size (in bytes) for a single
    /// `(tenant_id, collection)` pair. Sums per-engine in-memory
    /// state: KV hash-table bytes, columnar flushed-segment byte
    /// count, vector-index byte count, and sparse-redb document
    /// range. Response payload is a u64 LE byte count.
    ///
    /// Used by `_system.dropped_collections.size_bytes_estimate` to
    /// surface "how much storage will a hard-delete reclaim?"
    /// without waiting for a purge cycle.
    QueryCollectionSize { tenant_id: u64, name: String },

    /// Walk a `HASH_CHAIN` collection's chain in install order from genesis
    /// over its raw stored rows. Read-only. The response payload is a
    /// MessagePack `ChainVerdict` naming the first break, if any.
    VerifyHashChain { collection: QualifiedCollection },

    /// Enforce retention on a timeseries collection: drop segments older than
    /// `decided_ms - max_age_ms`. `decided_ms` is the one clock read the leader
    /// took, so every replica drops at one cutoff.
    ///
    /// `aggregates` lists every continuous aggregate the catalog roots at
    /// `collection`. Retention folds an expiring partition into those
    /// aggregates before it removes it, so the core refuses the pass while
    /// one of them is not registered on it at that incarnation. The pass
    /// retries.
    EnforceTimeseriesRetention {
        collection: QualifiedCollection,
        max_age_ms: i64,
        decided_ms: i64,
        aggregates: Vec<super::timeseries::AggregateIncarnation>,
    },

    /// Bitemporal audit-retention purge for the graph edge store.
    ///
    /// Deletes versioned edge rows (in `edge_store/temporal` layout) where
    /// `system_from_ms < cutoff_system_ms` AND a newer version of the same
    /// base key exists. Never deletes the single surviving (latest) version
    /// of a base key, even if it is older than the cutoff — "audit retain"
    /// reclaims only *superseded* history, not the current row.
    /// Emits one `RecordType::TemporalPurge` WAL record per purged batch.
    TemporalPurgeEdgeStore {
        tenant_id: u64,
        collection: QualifiedCollection,
        cutoff_system_ms: i64,
    },

    /// Bitemporal audit-retention purge for the DocumentStrict versioned
    /// tables (`documents_versioned` + `indexes_versioned`). Same semantics
    /// as `TemporalPurgeEdgeStore`: drop versions older than `cutoff_system_ms`
    /// when a newer version of the same `(tenant, coll, doc_id)` exists;
    /// never drop the single surviving version. Deletes index-version rows
    /// keyed to the purged document versions in the same transaction.
    TemporalPurgeDocumentStrict {
        tenant_id: u64,
        collection: QualifiedCollection,
        cutoff_system_ms: i64,
    },

    /// Bitemporal audit-retention purge for plain columnar collections.
    /// Reuses the timeseries max-system-ts axis on partition meta: any
    /// partition whose `max_system_ts < cutoff_system_ms` and whose max
    /// column version has been superseded by a later partition is removed.
    /// Non-bitemporal columnar collections are a no-op (collection is
    /// expected to be flagged bitemporal by the caller).
    ///
    /// `aggregates` lists every continuous aggregate the catalog roots at
    /// `collection`, as in `EnforceTimeseriesRetention`. A timeseries
    /// collection's purge removes partitions, so the core refuses it while
    /// one of them is not registered on it at that incarnation. A plain
    /// columnar collection roots no aggregate, and its list is empty.
    /// `decided_ms` is the one clock read the leader took.
    TemporalPurgeColumnar {
        tenant_id: u64,
        collection: QualifiedCollection,
        cutoff_system_ms: i64,
        decided_ms: i64,
        aggregates: Vec<super::timeseries::AggregateIncarnation>,
    },

    /// Bitemporal audit-retention purge for CRDT (Loro-backed) collections.
    /// Drops archived row versions whose `_ts_system < cutoff_system_ms`
    /// from the per-collection bitemporal history sibling. Never removes
    /// the live row, so `AS OF now()` reads remain correct post-purge.
    TemporalPurgeCrdt {
        tenant_id: u64,
        collection: QualifiedCollection,
        cutoff_system_ms: i64,
    },

    /// Bitemporal audit-retention purge for the array engine.
    ///
    /// Drops superseded tile versions (those with `system_from_ms <
    /// cutoff_system_ms` where a newer version of the same tile key
    /// exists) from the array's bitemporal storage. The single surviving
    /// (latest) version of each tile is never removed. Arrays are
    /// globally-scoped — `tenant_id` carries the sentinel value `0`.
    TemporalPurgeArray {
        tenant_id: u64,
        /// Global array id from `ArrayCatalogEntry::name`. Arrays are
        /// not yet tenant-scoped.
        array_id: String,
        cutoff_system_ms: i64,
    },

    /// Alter the bitemporal retention policy or the georef of an array.
    ///
    /// All real work (catalog rewrite + registry update) is done on the
    /// Control Plane before this op is emitted. The Data Plane handler
    /// returns an 8-byte LE u64 acknowledgement (new `audit_retain_ms`
    /// if set, or 0). This variant exists so the alter command travels
    /// through the standard plan dispatch path and its permission is
    /// classified as `Admin`.
    ///
    /// Double-`Option` semantics:
    /// - `None`          = field omitted from SET clause; do not change.
    /// - `Some(None)`    = SET to NULL (unregister from retention registry).
    /// - `Some(Some(v))` = SET to v.
    AlterArray {
        /// Global array id (name). Arrays are not yet tenant-scoped.
        array_id: String,
        audit_retain_ms: Option<Option<i64>>,
        minimum_audit_retain_ms: Option<Option<u64>>,
        /// Re-encoded `ArraySchema` with the new georef. `None` = schema
        /// unchanged. Its content hash must equal the stored `schema_hash`.
        schema_msgpack: Option<Vec<u8>>,
    },

    /// Apply retention to continuous aggregate buckets managed by
    /// the aggregate manager. Drops materialized buckets older than
    /// each aggregate's configured retention_period_ms, for the request's
    /// database and tenant. `decided_ms` is the one clock read the leader took.
    ApplyContinuousAggRetention { decided_ms: i64 },

    /// Query the watermark for a named continuous aggregate.
    /// Returns JSON-serialized `WatermarkState`.
    QueryAggregateWatermark { aggregate_name: String },

    /// Query all entries from a collection's last-value cache.
    /// Returns MessagePack `Vec<(u64, i64, f64)>` — (series_id, ts, value).
    /// A read at a system-time cut (`TxnSnapshot`, `Pinned`, `AsOf`) returns
    /// each series' last value as of the cut.
    QueryLastValues {
        collection: QualifiedCollection,
        #[serde(default)]
        system_time: nodedb_types::SystemTimeScope,
    },

    /// Query a single series from a collection's last-value cache.
    /// Returns MessagePack `Option<(i64, f64)>` — (ts, value). A read at a
    /// system-time cut returns the series' last value as of the cut.
    QueryLastValue {
        collection: QualifiedCollection,
        series_id: u64,
        #[serde(default)]
        system_time: nodedb_types::SystemTimeScope,
    },

    /// Calvin deterministic executor: static-set multi-shard transaction.
    ///
    /// The Calvin scheduler dispatches this variant after lock acquisition for
    /// transactions whose read/write set is fully known at submission time (the
    /// common case). Only the vShard's data-group leader dispatches it. The
    /// Data Plane handler validates the read-set and stages `plans` without
    /// mutating base. Once the global verdict is commit, the scheduler
    /// resolves the staged plans into a redo record (`CalvinResolve`) and
    /// proposes it to the data group. Every replica installs it from the log
    /// (`ApplyTransactionRedo`).
    ///
    /// NOTE: This variant occupies the same msgpack positional tag as the
    /// original `CalvinExecute` variant it replaces, preserving wire
    /// compatibility with any in-flight log entries from before the rename.
    CalvinExecuteStatic {
        /// Sequencer epoch this transaction belongs to.
        epoch: u64,
        /// Zero-based position within the epoch batch.
        position: u32,
        /// Tenant scope for all plans in this batch.
        tenant_id: TenantId,
        /// Physical plans to execute atomically.
        plans: Vec<super::PhysicalPlan>,
        /// Wall-clock ms read once on the sequencer leader at epoch creation.
        /// Used by engine handlers as the deterministic time anchor (bitemporal
        /// sys_from, KV TTL expire_at, timeseries system_ms) instead of reading
        /// the wall clock independently.
        epoch_system_ms: i64,
        /// The transaction's read-set from the replicated `TxClass`. Each
        /// participant checks its own vShard's reads at stage and votes
        /// `SerializationConflict` when one holds a committed version above
        /// `snapshot_ordinal`.
        #[serde(default)]
        versioned_reads: Vec<VersionedReadEntry>,
        /// Indexes into `plans` of the plans a trigger body buffered. Their
        /// rows commit under `Trigger`, so they fire no trigger. Empty for a
        /// transaction no body joined.
        #[serde(default)]
        body_plans: Vec<u32>,
        /// The ordinal every read of the transaction observed. `None` for a
        /// transaction with no snapshot (autocommit): its stage validates
        /// nothing.
        #[serde(default)]
        snapshot_ordinal: Option<i64>,
    },

    /// Calvin dependent-read executor: a passive participant reads its keys
    /// and returns their values for broadcast.
    ///
    /// The data-group leader of each passive vShard dispatches it once the
    /// transaction holds its locks there. The Data Plane handler reads each
    /// key from base storage and returns a zerompk-encoded
    /// `Vec<(PassiveReadKeyId, Value)>`: the stored bytes as `Value::Bytes`,
    /// `Value::Null` for an absent row. A successful read votes commit. The
    /// scheduler proposes the payload as a `ReplicatedWrite::CalvinReadResult`
    /// to the data group of every active vShard.
    CalvinExecutePassive {
        /// Sequencer epoch this transaction belongs to.
        epoch: u64,
        /// Zero-based position within the epoch batch.
        position: u32,
        /// Tenant scope.
        tenant_id: TenantId,
        /// Keys to read on this passive vshard.
        keys_to_read: Vec<PassiveReadKey>,
    },

    /// Calvin dependent-read executor: active participant writes with
    /// injected read values.
    ///
    /// Dispatched by the scheduler to active vshards (those holding write
    /// keys) once all passive read results have been received. The
    /// `injected_reads` map is keyed by `PassiveReadKeyId` and carries the
    /// values broadcast by the passive participants.
    ///
    /// OLLP verification: before writing, the handler checks whether the
    /// predicate match in the txn's read set still matches the actual rows
    /// in the engine. If mismatched, returns `OllpRetryRequired` status
    /// and does NOT write. The OLLP orchestrator on the Control Plane
    /// interprets this status and retries via `Inbox::submit`.
    CalvinExecuteActive {
        /// Sequencer epoch this transaction belongs to.
        epoch: u64,
        /// Zero-based position within the epoch batch.
        position: u32,
        /// Tenant scope.
        tenant_id: TenantId,
        /// Physical plans to execute atomically.
        plans: Vec<super::PhysicalPlan>,
        /// Read values injected from passive participants.
        /// `BTreeMap` for deterministic iteration order (determinism contract).
        injected_reads: BTreeMap<PassiveReadKeyId, Value>,
        /// Wall-clock ms read once on the sequencer leader at epoch creation.
        /// Same semantics as `CalvinExecuteStatic::epoch_system_ms`.
        epoch_system_ms: i64,
        /// The transaction's read-set, validated against `snapshot_ordinal`
        /// exactly like `CalvinExecuteStatic::versioned_reads`.
        #[serde(default)]
        versioned_reads: Vec<VersionedReadEntry>,
        /// See `CalvinExecuteStatic::snapshot_ordinal`.
        #[serde(default)]
        snapshot_ordinal: Option<i64>,
    },

    /// Rebuild a collection's indexes (HNSW, full-text, graph CSR) on
    /// this core.
    ///
    /// `index_name` narrows the rebuild to one kind: `hnsw`, `fts` or
    /// `csr`. `None` rebuilds every kind the collection has.
    ///
    /// Each rebuild runs off the core while the core keeps serving reads
    /// and writes. Writes made during the build are replayed onto the
    /// rebuilt index at cutover, and the core swaps it in on a later tick.
    /// With `concurrent = true` the core answers once the rebuilds have
    /// started. With `concurrent = false` it answers once they have cut
    /// over, or `DeadlineExceeded` at the request deadline; the rebuilds
    /// still complete.
    ///
    /// Errors when a rebuild of the collection already runs
    /// (`ObjectNotInPrerequisiteState`), when a rebuild cannot start, or,
    /// with `concurrent = false`, when a rebuild is discarded.
    RebuildIndex {
        collection: QualifiedCollection,
        index_name: Option<String>,
        concurrent: bool,
    },

    /// Persist a synonym group to the FTS backend on this core.
    ///
    /// Called after the Control Plane has already written to the catalog and
    /// updated the in-memory registry. The Data Plane handler writes the group
    /// to the `FtsIndex` meta store so query-time expansion can find it.
    PutSynonymGroup {
        tenant_id: u64,
        /// Serialized `SynonymGroupRecord` (JSON).
        record_json: String,
    },

    /// Remove a synonym group from the FTS backend on this core.
    ///
    /// Called after the Control Plane has already removed it from the catalog.
    DeleteSynonymGroup { tenant_id: u64, name: String },

    /// Replace this core's user-defined CRS set.
    ///
    /// Sent to every core after a committed `CREATE` or `DROP
    /// SPATIAL_REF_SYS`, and after a metadata image replaced the catalog.
    /// The set is whole, so a core never holds part of a change.
    SetCustomCrsSet { set: nodedb_crs::CustomCrsSet },

    /// Execute a point write at STATEMENT time by STAGING it into the
    /// per-transaction overlay, instead of buffering it for COMMIT.
    ///
    /// `plan` is a single point-write `DocumentOp` (`PointPut` / `PointInsert`
    /// / `PointDelete` / `PointUpdate`). The Data Plane handler evaluates the
    /// write against BASE ∪ OVERLAY: it raises constraint violations
    /// (unique / primary-key) immediately, computes the real affected-row
    /// count, and records the resulting body (or tombstone) in the overlay so
    /// a subsequent same-transaction read-modify-write observes it. It does
    /// NOT make the write durable — COMMIT resolves the overlay into the
    /// transaction's redo record, and the redo install remains the sole
    /// durable apply. Keyed by the request's `txn_id`.
    ///
    /// `check_facts` holds the subquery values of every subquery `CHECK` on
    /// the written collections. The stage is the one place such a constraint
    /// is judged: COMMIT, replicas and WAL replay store the judged image.
    StageWrite {
        plan: Box<super::PhysicalPlan>,
        check_facts: Vec<CheckFacts>,
    },

    /// Drop the per-transaction staging overlay for a completed (committed
    /// or rolled-back) transaction on this core.
    ///
    /// The overlay (`crate::data::executor::handlers::transaction::overlay::TxnOverlay`)
    /// holds not-yet-durable writes staged during a transaction; once the
    /// transaction resolves, its overlay entry must be released so it does
    /// not leak across the `CoreLoop`'s lifetime. `HashMap::remove` on an
    /// absent key is a no-op, so this is safe to dispatch even when no
    /// overlay was ever populated for the given `txn_id`.
    DropTxnOverlay { txn_id: nodedb_types::id::TxnId },

    /// Mark a savepoint in the per-transaction staging overlays.
    ///
    /// A core holds one value/TTL, one GRAPH and one ARRAY overlay per
    /// transaction, shared by every vShard it hosts. The core records the
    /// three undo-journal lengths under `savepoint`. The Control Plane sends
    /// the mark through each vShard the transaction has staged to, so a core
    /// can receive it more than once. The core keeps its first record: no
    /// write stages between those sends. `savepoint` is unique for the
    /// transaction and grows with each mark. In-memory only, no WAL.
    MarkSavepoint {
        txn_id: nodedb_types::id::TxnId,
        savepoint: u64,
    },

    /// Roll the per-transaction staging overlays back to a savepoint.
    ///
    /// Replays each overlay's undo journal in reverse down to the length the
    /// core recorded under `savepoint`, restoring each prior slot or removing
    /// it when absent, then truncates the journal there. A core with no
    /// record had no staged vShard at the mark, so its overlays rewind to
    /// empty. The core drops its records of later savepoints. The
    /// transaction stays open. In-memory only.
    RollbackToSavepoint {
        txn_id: nodedb_types::id::TxnId,
        savepoint: u64,
    },

    /// Discard the staged writes of a Calvin transaction.
    ///
    /// Dispatched by the leader's scheduler when the slice ends with no log
    /// entry (an abort verdict, or a COMMIT for a slice with no write), and
    /// by a demoted leader for state it staged. The handler removes the
    /// staged plans keyed by `(epoch, position)` and fires nothing — no base
    /// mutation, no side effects. Absent key is an idempotent no-op.
    CalvinDrop { epoch: u64, position: u32 },

    /// Read one part of a committing transaction's resolved redo, WITHOUT
    /// mutating base.
    ///
    /// Part `0` checks the transaction's guards, resolves its staged writes
    /// into the engine-native WAL sub-record shapes the autocommit paths
    /// produce, and opens a resolve cursor on the owning core. Every part
    /// holds whole redo frames of at most `max_part_bytes`, or one frame
    /// past that bound alone. A later request names the next part. The
    /// cursor closes with its last part, and when the transaction's overlay
    /// drops on commit, rollback or reap. A repeated part `0` resolves again
    /// and replaces the cursor.
    ///
    /// The response payload is a zerompk-encoded [`super::ResolvedTxnPart`].
    ///
    /// `plans` is the transaction's buffered write set. Only part `0` reads
    /// it: the walk classifies every op and names the collections whose
    /// overlay entries serialize. An op class with no resolve serializer
    /// raises a typed error, so no op class drops from the redo. The core
    /// reads no declared columns from `plans`, so a KV op there can be
    /// pending.
    ResolveTxnPart {
        txn_id: nodedb_types::id::TxnId,
        plans: Vec<super::PhysicalPlan>,
        part: u32,
        max_part_bytes: u64,
    },

    /// Read one part of a staged Calvin slice's resolved redo, WITHOUT
    /// mutating base.
    ///
    /// The resolve of `ResolveTxnPart`, sourced from Calvin's own staging
    /// state instead of a session transaction's: the plans buffered in the
    /// core's `commit_pending` under `(epoch, position, vshard)` and the
    /// per-core staging overlay written under the corresponding synthetic
    /// `TxnId` (see `calvin_synthetic_txn_id`). Dispatched by the scheduler
    /// once the global verdict is commit. Part `0` resolves the slice into
    /// its resolve spill file and opens its cursor. A later request names
    /// the next part. A repeated part `0` resolves again: the staged state
    /// stays until the install consumes it, and the resolve is deterministic,
    /// so every attempt reads the same parts. The scheduler proposes the
    /// parts as a stamped `TransactionRedo` stream, and
    /// `ApplyTransactionRedo` installs it.
    ///
    /// The response payload is a zerompk-encoded
    /// [`super::CalvinResolvedPart`].
    CalvinResolve {
        epoch: u64,
        position: u32,
        part: u32,
        max_part_bytes: u64,
    },

    /// Read one page of a committed chunked redo's content back from this
    /// node's WAL, WITHOUT mutating anything.
    ///
    /// `stream` is the server's encoding of the redo's stream reference: the
    /// WAL position, length and checksum of each chunk. The core reads the
    /// chunks through its own WAL reader from content offset `from`, a
    /// record boundary: `0`, or the `next` of the previous page. It returns
    /// the records of `section` it meets, at most `max_page_bytes` of them,
    /// or one record past that bound alone. It also stops after reading
    /// `max_page_bytes` of other records, so one page reads a bounded
    /// stretch of the content.
    ///
    /// The Control Plane binds a chunked redo's identities from the
    /// `Identities` pages before the redo installs, and stages its change
    /// events from the `RowChanges` pages once it installed.
    ///
    /// The response payload is a zerompk-encoded
    /// [`super::RedoStreamPage`].
    ReadRedoStreamPage {
        stream: Vec<u8>,
        section: super::RedoStreamSection,
        from: u64,
        max_page_bytes: u64,
    },

    /// Apply one committed transaction's resolved redo record on the core that
    /// owns its vShard.
    ///
    /// Every replica runs this from the vShard's data-group Raft log, in log
    /// order, and installs the same post-images. The write funnel appends
    /// `redo` to this node's WAL as one `TransactionRedo` record before the
    /// dispatch, so restart replay reproduces the apply.
    ///
    /// `redo` is the zerompk-encoded redo record. `collections` names every
    /// collection the transaction wrote; each gets a collection-floor write
    /// version at the record's LSN. `sum_targets` is the materialized-sum
    /// resolution the transaction's document writes fold into their targets.
    /// `origin` decides which commit-boundary checks the apply runs.
    ///
    /// `calvin` is set when the record is a committed Calvin slice. The
    /// install then stamps the slice's ordinal on the core clock, consumes
    /// the slice's staged state when this core staged it, and answers the
    /// reply `calvin.reply` describes.
    ///
    /// `reads` is the transaction's read set and `snapshot_ordinal` the one
    /// ordinal every read of it observed. When `snapshot_ordinal` is set, the
    /// apply refuses the record with `SerializationConflict` on every
    /// replica when a read entry homed on this vShard, or a row the record
    /// replaces or deletes, holds a committed version above the snapshot.
    /// A Calvin slice carries neither: its stage vote validated it.
    ///
    /// `pins` is the config content the proposer pinned for the validate.
    /// A stream marker carries none: its content header carries them.
    ApplyTransactionRedo {
        redo: Vec<u8>,
        collections: Vec<String>,
        sum_targets: Vec<super::RedoSumTargets>,
        origin: super::RedoOrigin,
        calvin: Option<super::CalvinInstall>,
        #[serde(default)]
        reads: Vec<VersionedReadEntry>,
        #[serde(default)]
        snapshot_ordinal: Option<i64>,
        #[serde(default)]
        pins: super::RedoPins,
    },

    /// Install one batch of a RESTORE as part of a Calvin transaction, on
    /// the vShard the batch names.
    ///
    /// It stages nothing. The transaction's resolve appends the batch's rows
    /// and edge versions to its redo record, each edge version applied at
    /// the transaction's ordinal, and its flush installs the record as a
    /// RESTORE. Its write keys are the rows and edges the batch writes.
    RestoreRedo(Box<super::RestoredRedo>),

    /// Purge every engine's history on this core below the cleanup horizon.
    ///
    /// A version goes once a newer version at or below `horizon` replaced it.
    /// The version each row shows at `horizon` stays, so every read at or
    /// above the horizon answers as before. A row deleted at or below the
    /// horizon leaves with its history. A collection in `retained` purges at
    /// its own horizon, or not at all. Arrays keep their audit window and are
    /// not purged here.
    ///
    /// The core purges at most `batch_units` stores (one engine of one
    /// collection each) per request and answers `{"remaining": n}`, the
    /// stores still due. The sender repeats the request until every core
    /// answers `0`. A request at another horizon starts another pass.
    ///
    /// `mirror_floors` limits each read-only mirror's stores, whatever the
    /// horizon or the retained list says.
    PurgeVersionsBelow {
        horizon: i64,
        batch_units: u32,
        retained: Vec<super::RetainedHistory>,
        mirror_floors: Vec<super::MirrorHistoryFloor>,
    },

    /// Read at most `limit` KV keys whose TTL passed on this core. The core
    /// first hands its expiry wheel's passed entries to its due set. It
    /// answers one msgpack array of `DueExpiry` and reaps nothing: the data
    /// group's leader proposes each reap through write admission.
    ///
    /// `skip_databases` names the read-only mirrors. Their expiries arrive
    /// through the log, so their due entries take no share of `limit`.
    KvDueExpiries {
        limit: u32,
        skip_databases: Vec<u64>,
    },

    /// Count this core's share of the graph node and edge gauges, and move
    /// the gauges by the change since the core's last count.
    ///
    /// `hosted_vshards` names every vShard this node hosts. The core counts a
    /// CSR node only when its home vShard is in the set and routes to this
    /// core, plus that node's live out-edges. The core answers no payload.
    RefreshGraphCount { hosted_vshards: Vec<u32> },

    /// Read this core's stored bytes, summed per `(vshard, database, tenant)`.
    ///
    /// `led_vshards` names every vShard whose Raft group this node leads. The
    /// core counts a collection only when its home vShard is in the set and
    /// routes to this core. The core answers one msgpack array of
    /// `(vshard_id, database_id, tenant_id, bytes)`. Each row names the led
    /// vShard its bytes count under. Only the storage sampler sends it.
    QueryStorageBytes { led_vshards: Vec<u32> },

    /// Stage one page of source rows onto the target vShard's core for a
    /// subsequent [`MetaOp::ClassifyStagedWrite`].
    ///
    /// Source rows are hash-partitioned on `join_col` (NULLs in a dedicated
    /// null partition) and spilled past per-partition budget so `MERGE` and
    /// `UPDATE ... FROM` never exceed Data-Plane or Control-Plane RAM limits.
    StageSourcePage {
        txn_id: nodedb_types::id::TxnId,
        stage_id: u64,
        source_label: String,
        join_col: String,
        page_index: u32,
        rows: Vec<Vec<u8>>,
    },

    /// Classify a staged source against the target collection (`MERGE` or
    /// `UPDATE ... FROM`) and either stage directly into `txn_overlays` or
    /// page classified arms back to the Control Plane.
    ///
    /// Part `0` classifies (in memory when unspilled, else via grace-hash
    /// partitioning) and returns the first [`super::StagedClassifyPage`];
    /// subsequent parts read remaining cursor pages until `eof`.
    ClassifyStagedWrite {
        txn_id: nodedb_types::id::TxnId,
        stage_id: u64,
        op: Box<super::DocumentOp>,
        part: u32,
        max_part_bytes: u64,
        stage_direct: bool,
    },

    /// Refuse one sequenced sync frame for good. The Control Plane refused
    /// it before any of it reached the core, for example on a missing grant.
    ///
    /// The core admits `provenance` as an ingest of the frame would. A fresh
    /// in-order frame consumes its sequence and answers `SyncRejected` with
    /// `violation`. A duplicate, gapped or fenced frame answers its gate
    /// status. The frame's data never travels, so nothing of it applies.
    SyncRefuse {
        collection: QualifiedCollection,
        provenance: nodedb_types::sync::wire::SyncProvenance,
        violation: nodedb_types::sync::violation::ViolationType,
    },

    /// Streamed Calvin static/multi-part executor: stage one part's local
    /// plans into the slice's synthetic overlay and active stage session.
    CalvinStagePart {
        /// Sequencer epoch this transaction belongs to.
        epoch: u64,
        /// Zero-based position within the epoch batch.
        position: u32,
        /// Tenant scope for all plans in this part.
        tenant_id: TenantId,
        /// Wall-clock ms read once on the sequencer leader at epoch creation.
        epoch_system_ms: i64,
        /// Physical plans of this part.
        plans: Vec<super::PhysicalPlan>,
        /// Indexes into `plans` (0-based within this part) of the plans a
        /// trigger body buffered.
        #[serde(default)]
        body_plans: Vec<u32>,
    },

    /// Streamed Calvin static/multi-part executor: finish staging by running
    /// commit-boundary and snapshot checks, settling returning images and
    /// reply, and publishing the pending commit entry.
    CalvinStageFinish {
        /// Sequencer epoch this transaction belongs to.
        epoch: u64,
        /// Zero-based position within the epoch batch.
        position: u32,
        /// Tenant scope for this slice.
        tenant_id: TenantId,
        /// Wall-clock ms read once on the sequencer leader at epoch creation.
        epoch_system_ms: i64,
        /// The transaction's read-set from the replicated `TxClass`.
        #[serde(default)]
        versioned_reads: Vec<VersionedReadEntry>,
        /// The ordinal every read of the transaction observed.
        #[serde(default)]
        snapshot_ordinal: Option<i64>,
    },
}
