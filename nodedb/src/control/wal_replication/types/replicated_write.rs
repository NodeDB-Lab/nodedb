// SPDX-License-Identifier: BUSL-1.1
//! Append-only Raft write wire ABI; variants must never be reordered.

use super::redo_chunk_wire::RedoBody;
use super::transaction_redo_wire::ReplicatedEventSource;
use super::wire_shapes::{
    ColumnarResolvedRow, ConstraintChangeOp, DocumentResolvedMutationWire, KvResolvedMutationWire,
    ReplicatedBatchEdge, ReplicatedSumTarget,
};
use crate::wal::RedoStreamId;
use nodedb_physical::physical_plan::document::MergeClauseOp;
use std::sync::Arc;

use nodedb_physical::physical_plan::{
    ColumnarInsertIntent, CrdtWriteVerb, DeclaredColumn, KvBatchIntent, KvCounterShape, RowSource,
    UpdateValue, ValidTimeBounds, ValidTimeChange, VectorDirectWriteIntent, VectorResolvedMutation,
};
use nodedb_types::{PayloadIndexKind, Surrogate, VectorQuantization, VectorStorageDtype};

#[derive(
    Debug,
    Clone,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub enum ReplicatedWrite {
    PointPut {
        collection: String,
        document_id: String,
        value: Vec<u8>,
        surrogate: u32,
        /// `(target collection, join value)` → target surrogate, resolved by
        /// the proposing node. No applying node can re-derive this from the
        /// source vShard alone.
        resolved_sum_targets: Vec<ReplicatedSumTarget>,
        /// RETURNING projection spec (`ReturningSpec`), msgpack-encoded.
        /// `None` when the statement has no RETURNING clause.
        returning: Option<Vec<u8>>,
        /// Read filters gating what `returning` can show back.
        rls_filters: Vec<u8>,
        /// Authenticated policy evaluated against the materialized row on apply.
        rls_write_check: nodedb_types::RlsWriteCheck,
        /// See `DocumentOp::PointPut::valid_time`: every replica makes the
        /// same change to the stored interval.
        valid_time: ValidTimeChange,
    },
    PointInsert {
        collection: String,
        document_id: String,
        value: Vec<u8>,
        if_absent: bool,
        surrogate: u32,
        /// See `PointPut::resolved_sum_targets`.
        resolved_sum_targets: Vec<ReplicatedSumTarget>,
        /// Target collections whose delta the proposing node split onto its own
        /// `ApplyBalanceDelta` entry because the target lives on a different
        /// vShard. Skipping this list double-counts the delta on apply.
        deferred_sum_targets: Vec<String>,
        /// See `PointPut::returning`.
        returning: Option<Vec<u8>>,
        /// See `PointPut::rls_filters`.
        rls_filters: Vec<u8>,
        /// See `PointPut::rls_write_check`.
        rls_write_check: nodedb_types::RlsWriteCheck,
        /// See `DocumentOp::PointInsert::valid_time`: every replica stores the
        /// version with this interval.
        valid_time: ValidTimeBounds,
    },
    PointDelete {
        collection: String,
        document_id: String,
        /// `None` when the key is unbound in its database: no row matches.
        surrogate: Option<u32>,
        /// See `PointPut::resolved_sum_targets`.
        resolved_sum_targets: Vec<ReplicatedSumTarget>,
        /// See `PointPut::returning`.
        returning: Option<Vec<u8>>,
        /// See `PointPut::rls_filters`.
        rls_filters: Vec<u8>,
    },
    PointUpdate {
        collection: String,
        document_id: String,
        updates: Vec<(String, nodedb_physical::physical_plan::UpdateValue)>,
        /// `None` when the key is unbound in its database: no row matches.
        surrogate: Option<u32>,
        /// See `PointPut::resolved_sum_targets`.
        resolved_sum_targets: Vec<ReplicatedSumTarget>,
        /// See `PointPut::returning`.
        returning: Option<Vec<u8>>,
        /// See `PointPut::rls_filters`.
        rls_filters: Vec<u8>,
        /// The collection's declared `PRIMARY KEY` column, so every applier
        /// enforces NOT NULL on the computed post-image, not only the proposer.
        declared_primary_key: Option<String>,
        /// See `DocumentOp::PointUpdate::valid_time`.
        valid_time: ValidTimeChange,
    },
    DocUpsert {
        collection: String,
        document_id: String,
        value: Vec<u8>,
        on_conflict_updates: Vec<(String, nodedb_physical::physical_plan::UpdateValue)>,
        surrogate: u32,
        /// See `PointPut::resolved_sum_targets`.
        resolved_sum_targets: Vec<ReplicatedSumTarget>,
        /// See `PointPut::returning`.
        returning: Option<Vec<u8>>,
        /// See `PointPut::rls_filters`.
        rls_filters: Vec<u8>,
        /// See `DocumentOp::Upsert::valid_time`.
        valid_time: Option<ValidTimeBounds>,
        /// See `DocumentOp::Upsert::on_conflict_valid_time`.
        on_conflict_valid_time: ValidTimeChange,
    },
    /// See `DocumentOp::BatchUpsert`: every replica judges the page alike.
    DocBatchUpsert {
        collection: String,
        documents: Vec<(String, Vec<u8>)>,
        surrogates: Vec<u32>,
        on_conflict_updates: Vec<(String, nodedb_physical::physical_plan::UpdateValue)>,
        /// See `PointPut::resolved_sum_targets`.
        resolved_sum_targets: Vec<ReplicatedSumTarget>,
        /// See `PointPut::returning`.
        returning: Option<Vec<u8>>,
        /// See `PointPut::rls_filters`.
        rls_filters: Vec<u8>,
        /// See `DocumentOp::BatchUpsert::valid_times`.
        valid_times: Vec<Option<ValidTimeBounds>>,
        /// See `DocumentOp::Upsert::on_conflict_valid_time`.
        on_conflict_valid_time: ValidTimeChange,
    },
    DocBatchInsert {
        collection: String,
        documents: Vec<(String, Vec<u8>)>,
        surrogates: Vec<u32>,
        /// See `BatchInsert::if_absent`: every replica skips the same rows.
        if_absent: bool,
        /// See `PointPut::resolved_sum_targets`.
        resolved_sum_targets: Vec<ReplicatedSumTarget>,
        /// See `PointInsert::deferred_sum_targets`.
        deferred_sum_targets: Vec<String>,
        /// See `PointPut::returning`.
        returning: Option<Vec<u8>>,
        /// See `PointPut::rls_filters`.
        rls_filters: Vec<u8>,
        /// See `PointPut::rls_write_check`.
        rls_write_check: nodedb_types::RlsWriteCheck,
        /// See `DocumentOp::BatchInsert::valid_times`.
        valid_times: Vec<ValidTimeBounds>,
    },
    VectorInsert {
        collection: String,
        vector: Vec<f32>,
        dim: usize,
        field_name: String,
        surrogate: u32,
        pk_bytes: Option<Vec<u8>>,
        provenance: Option<Vec<u8>>,
    },
    VectorBatchInsert {
        collection: String,
        vectors: Vec<Vec<f32>>,
        dim: usize,
        surrogates: Vec<u32>,
    },
    VectorDelete {
        collection: String,
        vector_id: u32,
    },
    SetVectorParams {
        collection: String,
        field_name: String,
        dim: usize,
        m: usize,
        ef_construction: usize,
        metric: String,
        index_type: String,
        pq_m: usize,
        ivf_cells: usize,
        ivf_nprobe: usize,
    },
    SparseInsert {
        collection: String,
        field_name: String,
        doc_id: String,
        entries: Vec<(u32, f32)>,
    },
    SparseDelete {
        collection: String,
        field_name: String,
        doc_id: String,
    },
    MultiVectorInsert {
        collection: String,
        field_name: String,
        document_surrogate: u32,
        pk_bytes: Option<Vec<u8>>,
        vectors: Vec<f32>,
        count: usize,
        dim: usize,
    },
    MultiVectorDelete {
        collection: String,
        field_name: String,
        document_surrogate: u32,
    },
    DeleteBySurrogate {
        collection: String,
        /// The row's bound surrogate. `None` when the key's home binds none.
        surrogate: Option<u32>,
        field_name: String,
        /// Sync provenance encoded as zerompk bytes.
        provenance: Option<Vec<u8>>,
    },
    /// Vector-primary insert family: `DirectInsert`, `DirectInsertIfAbsent`,
    /// and `DirectUpsert`, told apart by `intent`. Every replica applies the
    /// same existence rule the leader did.
    DirectUpsert {
        collection: String,
        field: String,
        surrogate: u32,
        /// UTF-8 of the declared primary key; followers bind `surrogate` to
        /// it instead of re-allocating.
        pk_bytes: Vec<u8>,
        vector: Vec<f32>,
        payload: Vec<u8>,
        quantization: VectorQuantization,
        storage_dtype: VectorStorageDtype,
        payload_indexes: Vec<(String, PayloadIndexKind)>,
        intent: VectorDirectWriteIntent,
        /// `ON CONFLICT DO UPDATE SET` patch; empty means whole-row replace.
        on_conflict_updates: Vec<(String, UpdateValue)>,
        /// See `ReplicatedWrite::PointPut::returning`.
        returning: Option<Vec<u8>>,
        /// See `ReplicatedWrite::PointPut::rls_filters`.
        rls_filters: Vec<u8>,
    },
    CrdtApply {
        collection: String,
        document_id: String,
        delta: Vec<u8>,
        peer_id: u64,
        provenance: Option<Vec<u8>>,
        /// Leader-admitted constraint fence; zero means no fence.
        constraint_version_required: u64,
        /// Leader-assigned surrogate for `document_id`, carried so every
        /// replica binds the SAME identity instead of each allocating its
        /// own on apply.
        surrogate: u32,
        /// The valid-time change the delta's row version takes, so every
        /// replica stamps the same interval.
        valid_time: ValidTimeChange,
    },
    ColumnarIngest {
        collection: String,
        payload: Vec<u8>,
        schema_bytes: Vec<u8>,
        /// Leader-assigned global surrogates, parallel to the rows in `payload`.
        surrogates: Vec<u32>,
        /// Sync provenance encoded as zerompk bytes.
        provenance: Option<Vec<u8>>,
        /// "json", "msgpack", or "ilp" — see `ColumnarOp::Insert::format`.
        format: String,
        /// INSERT / INSERT IF ABSENT / UPSERT — see `ColumnarInsertIntent`.
        intent: ColumnarInsertIntent,
        /// `ON CONFLICT (pk) DO UPDATE SET field = expr` assignments.
        on_conflict_updates: Vec<(String, UpdateValue)>,
        /// The stamps of each row of a RESTORE re-issue, index-aligned with
        /// the rows in `payload` (`ColumnarOp::Insert::restored_versions`).
        /// Every replica installs each row at these stamps. Empty for every
        /// other insert.
        restored_versions: Vec<nodedb_types::columnar::RestoredVersion>,
        /// RETURNING projection spec (`ReturningSpec`), msgpack-encoded.
        returning: Option<Vec<u8>>,
        /// Read filters (`Vec<ScanFilter>`) gating what `returning` can show.
        rls_filters: Vec<u8>,
    },
    TimeseriesIngest {
        collection: String,
        payload: Vec<u8>,
        format: String,
        /// Leader-assigned global surrogates, parallel to the rows in `payload`.
        surrogates: Vec<u32>,
        /// The timestamp, in epoch milliseconds, of every row that carries
        /// none. The proposer reads its clock once, and every replica stores
        /// the same instant.
        default_timestamp_ms: i64,
        /// Sync provenance encoded as zerompk bytes.
        provenance: Option<Vec<u8>>,
        /// RETURNING projection spec (`ReturningSpec`), msgpack-encoded.
        returning: Option<Vec<u8>>,
        /// Read filters (`Vec<ScanFilter>`) gating what `returning` can show.
        rls_filters: Vec<u8>,
    },
    FtsIndex {
        collection: String,
        /// Leader-assigned global surrogate for the document.
        surrogate: u32,
        /// `(field, text)` per top-level string field.
        fields: Vec<(String, String)>,
        /// Sync provenance encoded as zerompk bytes.
        provenance: Option<Vec<u8>>,
    },
    FtsDelete {
        collection: String,
        /// Leader-assigned global surrogate for the document. `None` when the
        /// key's home binds none.
        surrogate: Option<u32>,
        /// Sync provenance encoded as zerompk bytes.
        provenance: Option<Vec<u8>>,
    },
    SpatialInsert {
        collection: String,
        field: String,
        /// Leader-assigned global surrogate for the row.
        surrogate: u32,
        geometry_bytes: Vec<u8>,
        /// Sync provenance encoded as zerompk bytes.
        provenance: Option<Vec<u8>>,
    },
    SpatialDelete {
        collection: String,
        field: String,
        /// Leader-assigned global surrogate for the row. `None` when the
        /// key's home binds none.
        surrogate: Option<u32>,
        /// Sync provenance encoded as zerompk bytes.
        provenance: Option<Vec<u8>>,
    },
    EdgePut {
        collection: String,
        src_id: String,
        label: String,
        dst_id: String,
        properties: Vec<u8>,
        /// Leader-assigned source surrogate.
        src_surrogate: u32,
        /// Leader-assigned global surrogate for the destination node (binding
        /// key = `dst_id.as_bytes()`).
        dst_surrogate: u32,
        /// `VALID_TIME <from>` of the write, ms since epoch. `None` takes the
        /// applying write's wall time.
        valid_from_ms: Option<i64>,
        /// `UNTIL <until>` of the write. `None` leaves the valid time open.
        valid_until_ms: Option<i64>,
    },
    EdgeDelete {
        collection: String,
        src_id: String,
        label: String,
        dst_id: String,
        /// Leader-assigned source surrogate.
        src_surrogate: u32,
        /// Leader-assigned global surrogate for the destination node (binding
        /// key = `dst_id.as_bytes()`).
        dst_surrogate: u32,
    },
    SetNodeLabels {
        node_id: String,
        labels: Vec<String>,
    },
    RemoveNodeLabels {
        node_id: String,
        labels: Vec<String>,
    },
    EdgePutBatch {
        edges: Vec<ReplicatedBatchEdge>,
    },
    EdgeDeleteBatch {
        edges: Vec<ReplicatedBatchEdge>,
    },
    KvPut {
        collection: String,
        /// The declared columns the proposer resolved. Every replica re-types
        /// the value under these, never under its own catalog.
        declared_columns: Arc<Vec<DeclaredColumn>>,
        key: Vec<u8>,
        value: Vec<u8>,
        ttl_ms: u64,
        /// Leader-assigned global surrogate (binding key = `key` raw bytes).
        surrogate: u32,
        /// Leader-resolved expiry clock; `None` when `ttl_ms == 0`.
        resolved_now_ms: Option<u64>,
        /// See `ReplicatedWrite::PointPut::returning`.
        returning: Option<Vec<u8>>,
        /// See `ReplicatedWrite::PointPut::rls_filters`.
        rls_filters: Vec<u8>,
        /// Sync provenance of a Lite KV push, encoded as zerompk bytes.
        provenance: Option<Vec<u8>>,
    },
    KvDelete {
        collection: String,
        keys: Vec<Vec<u8>>,
        /// See `ReplicatedWrite::PointPut::returning`.
        returning: Option<Vec<u8>>,
        /// See `ReplicatedWrite::PointPut::rls_filters`.
        rls_filters: Vec<u8>,
        /// Sync provenance of a Lite KV push, encoded as zerompk bytes.
        provenance: Option<Vec<u8>>,
    },
    KvInsert {
        collection: String,
        /// See `KvPut::declared_columns`.
        declared_columns: Arc<Vec<DeclaredColumn>>,
        key: Vec<u8>,
        value: Vec<u8>,
        ttl_ms: u64,
        /// Leader-assigned global surrogate (binding key = `key` raw bytes).
        surrogate: u32,
        /// See `KvPut::resolved_now_ms`.
        resolved_now_ms: Option<u64>,
        /// See `ReplicatedWrite::PointPut::returning`.
        returning: Option<Vec<u8>>,
        /// See `ReplicatedWrite::PointPut::rls_filters`.
        rls_filters: Vec<u8>,
    },
    KvInsertOnConflictUpdate {
        collection: String,
        /// See `KvPut::declared_columns`.
        declared_columns: Arc<Vec<DeclaredColumn>>,
        key: Vec<u8>,
        value: Vec<u8>,
        ttl_ms: u64,
        updates: Vec<(String, nodedb_physical::physical_plan::UpdateValue)>,
        surrogate: u32,
        /// See `KvPut::resolved_now_ms`.
        resolved_now_ms: Option<u64>,
        /// See `ReplicatedWrite::PointPut::returning`.
        returning: Option<Vec<u8>>,
        /// See `ReplicatedWrite::PointPut::rls_filters`.
        rls_filters: Vec<u8>,
    },
    KvBatchPut {
        collection: String,
        /// See `KvPut::declared_columns`.
        declared_columns: Arc<Vec<DeclaredColumn>>,
        entries: Vec<(Vec<u8>, Vec<u8>)>,
        ttl_ms: u64,
        /// See `KvOp::BatchPut::intent`. Every replica judges a stored key
        /// by the same rule.
        intent: KvBatchIntent,
        surrogates: Vec<u32>,
        /// See `KvPut::resolved_now_ms`.
        resolved_now_ms: Option<u64>,
        /// See `ReplicatedWrite::PointPut::returning`.
        returning: Option<Vec<u8>>,
        /// See `ReplicatedWrite::PointPut::rls_filters`.
        rls_filters: Vec<u8>,
    },
    KvExpire {
        collection: String,
        key: Vec<u8>,
        ttl_ms: u64,
        /// Leader-resolved expiry clock; always `Some` for EXPIRE.
        resolved_now_ms: Option<u64>,
    },
    KvPersist {
        collection: String,
        key: Vec<u8>,
    },
    KvIncr {
        collection: String,
        /// See `KvPut::declared_columns`.
        declared_columns: Arc<Vec<DeclaredColumn>>,
        key: Vec<u8>,
        delta: i64,
        ttl_ms: u64,
        surrogate: u32,
        /// See `KvPut::resolved_now_ms`.
        resolved_now_ms: Option<u64>,
        /// The row an absent key becomes.
        shape: KvCounterShape,
    },
    KvIncrFloat {
        collection: String,
        /// See `KvPut::declared_columns`.
        declared_columns: Arc<Vec<DeclaredColumn>>,
        key: Vec<u8>,
        /// The client's decimal text.
        delta: String,
        surrogate: u32,
        /// The row an absent key becomes.
        shape: KvCounterShape,
    },
    KvCas {
        collection: String,
        /// See `KvPut::declared_columns`.
        declared_columns: Arc<Vec<DeclaredColumn>>,
        key: Vec<u8>,
        expected: Vec<u8>,
        new_value: Vec<u8>,
        surrogate: u32,
    },
    KvGetSet {
        collection: String,
        /// See `KvPut::declared_columns`.
        declared_columns: Arc<Vec<DeclaredColumn>>,
        key: Vec<u8>,
        new_value: Vec<u8>,
        surrogate: u32,
        /// Read filters gating the OLD value this op hands back — see
        /// `KvOp::GetSet::rls_filters`. `GetSet` has no RETURNING projection,
        /// only this read gate.
        rls_filters: Vec<u8>,
    },
    KvRegisterSortedIndex {
        collection: String,
        index_name: String,
        sort_columns: Vec<(String, String)>,
        key_column: String,
        window_type: String,
        window_timestamp_column: String,
        window_start_ms: u64,
        window_end_ms: u64,
    },
    KvDropSortedIndex {
        index_name: String,
    },
    KvRegisterIndex {
        collection: String,
        field: String,
        field_position: usize,
        backfill: bool,
    },
    KvDropIndex {
        collection: String,
        field: String,
    },
    KvFieldSet {
        collection: String,
        /// See `KvPut::declared_columns`.
        declared_columns: Arc<Vec<DeclaredColumn>>,
        key: Vec<u8>,
        updates: Vec<(String, Vec<u8>)>,
        surrogate: u32,
        /// See `KvOp::FieldSet::if_present`.
        if_present: bool,
        /// See `ReplicatedWrite::PointPut::returning`.
        returning: Option<Vec<u8>>,
        /// See `ReplicatedWrite::PointPut::rls_filters`.
        rls_filters: Vec<u8>,
    },
    KvTransfer {
        collection: String,
        /// See `KvPut::declared_columns`.
        declared_columns: Arc<Vec<DeclaredColumn>>,
        source_key: Vec<u8>,
        dest_key: Vec<u8>,
        field: String,
        /// The amount, typed by the field it moves.
        amount: nodedb_physical::physical_plan::TransferAmount,
        debit_surrogate: u32,
        credit_surrogate: u32,
    },
    KvTransferItem {
        source_collection: String,
        dest_collection: String,
        /// The destination's columns. See `KvPut::declared_columns`.
        declared_columns: Arc<Vec<DeclaredColumn>>,
        item_key: Vec<u8>,
        dest_key: Vec<u8>,
        surrogate: u32,
    },
    ArrayOp {
        array: String,
        op_bytes: Vec<u8>,
        /// The bound surrogate of a put's cell, assigned at the array's home
        /// by the proposer. `None` for a delete or erasure, which names a
        /// coordinate and creates no row.
        cell_surrogate: Option<u32>,
        schema_hlc_bytes: [u8; 18],
        provenance: Option<Vec<u8>>,
        /// See `ArrayCellPut::incarnation`.
        incarnation: nodedb_types::Hlc,
    },
    ArraySchema {
        array: String,
        snapshot_payload: Vec<u8>,
        schema_hlc_bytes: [u8; 18],
    },
    BulkDml {
        collection: String,
        filters: Vec<u8>,
        is_update: bool,
        updates: Vec<(String, nodedb_physical::physical_plan::UpdateValue)>,
        /// See `PointPut::resolved_sum_targets`. A replica re-derives which rows
        /// match, but not which target row each credits — that came from the
        /// proposing node's scan of the target collection's catalog.
        resolved_sum_targets: Vec<ReplicatedSumTarget>,
        /// See `PointPut::returning`.
        returning: Option<Vec<u8>>,
        /// See `PointPut::rls_filters`.
        rls_filters: Vec<u8>,
        /// See `PointUpdate::declared_primary_key`. `None` on the delete arm
        /// (`is_update = false`), which has no post-image to check.
        declared_primary_key: Option<String>,
        /// See `DocumentOp::BulkUpdate::valid_time`. Unchanged on the delete
        /// arm.
        valid_time: ValidTimeChange,
    },
    ColumnarBulkDml {
        collection: String,
        filters: Vec<u8>,
        is_update: bool,
        updates: Vec<(String, nodedb_physical::physical_plan::UpdateValue)>,
    },
    CrdtImportCollection {
        tenant_id: u64,
        collection: String,
        bytes: Vec<u8>,
    },
    CrdtListInsert {
        collection: String,
        document_id: String,
        list_path: String,
        index: u64,
        /// The inserted block's fields: a native object body, see
        /// `nodedb_physical::physical_plan::crdt::fields_body`.
        fields: Vec<u8>,
        /// Surrogate of the parent document hosting this block list. See
        /// `ReplicatedWrite::CrdtApply::surrogate`.
        surrogate: u32,
    },
    CrdtListDelete {
        collection: String,
        document_id: String,
        list_path: String,
        index: u64,
        /// See `ReplicatedWrite::CrdtListInsert::surrogate`.
        surrogate: u32,
    },
    CrdtListMove {
        collection: String,
        document_id: String,
        list_path: String,
        from_index: u64,
        to_index: u64,
        /// See `ReplicatedWrite::CrdtListInsert::surrogate`.
        surrogate: u32,
    },
    CrdtDocUpsert {
        collection: String,
        document_id: String,
        surrogate: u32,
        /// The row's fields: a native object body, see
        /// `nodedb_physical::physical_plan::crdt::fields_body`.
        fields: Vec<u8>,
        partial: bool,
        /// The statement verb, so a decoded plan matches the proposed one.
        verb: CrdtWriteVerb,
        /// See `CrdtOp::DocUpsert::valid_time`: every replica stores the
        /// same interval.
        valid_time: ValidTimeChange,
        /// See `ReplicatedWrite::PointPut::returning`.
        returning: Option<Vec<u8>>,
        /// See `ReplicatedWrite::PointPut::rls_filters`.
        rls_filters: Vec<u8>,
    },
    CrdtDocDelete {
        collection: String,
        document_id: String,
        /// `None` when the key is unbound in its database: no row matches.
        surrogate: Option<u32>,
        /// See `ReplicatedWrite::PointPut::returning`.
        returning: Option<Vec<u8>>,
        /// See `ReplicatedWrite::PointPut::rls_filters`.
        rls_filters: Vec<u8>,
    },
    /// `TRUNCATE` of a CRDT document collection. Every applier removes the
    /// rows its own state holds, from the Loro document and its projection.
    CrdtDocTruncate {
        collection: String,
        /// `TRUNCATE ... RESTART IDENTITY`. The applying node resets the
        /// collection's sequences after the removal.
        restart_identity: bool,
        /// See `PointUpdate::declared_primary_key`. Names the column each
        /// removed row's identity is read from on every applier.
        declared_primary_key: Option<String>,
    },
    /// A passive vShard's read of Calvin txn `(epoch, position)`, for the
    /// dependent-read barrier of an active vShard. `values` is the
    /// zerompk-encoded `Vec<(PassiveReadKeyId, Value)>` the read returned.
    /// `refused` marks a read that failed: `values` is empty, and the
    /// barrier votes abort at once.
    CalvinReadResult {
        epoch: u64,
        position: u32,
        passive_vshard: u32,
        tenant_id: u64,
        values: Vec<u8>,
        refused: bool,
    },
    DocTruncate {
        collection: String,
        restart_identity: bool,
        /// See `BulkDml::resolved_sum_targets` — every row in the truncated
        /// collection takes its contribution off a resolved target.
        resolved_sum_targets: Vec<ReplicatedSumTarget>,
        /// See `PointUpdate::declared_primary_key`. Names the column each
        /// removed row's identity is read from on every applier.
        declared_primary_key: Option<String>,
    },
    KvTruncate {
        collection: String,
        /// `TRUNCATE ... RESTART IDENTITY`; the applying node resets the
        /// collection's sequences after the clear.
        restart_identity: bool,
    },
    ConstraintChange {
        collection: String,
        op: ConstraintChangeOp,
        constraint_version: u64,
        constraints: Vec<Vec<u8>>,
    },
    ArrayCellPut {
        array: String,
        cells_msgpack: Vec<u8>,
        provenance: Option<Vec<u8>>,
        /// The array incarnation the proposer wrote against. A replica
        /// routes the write to that incarnation wherever it lives.
        incarnation: nodedb_types::Hlc,
    },
    ArrayCellDelete {
        array: String,
        coords_msgpack: Vec<u8>,
        provenance: Option<Vec<u8>>,
        /// See `ArrayCellPut::incarnation`.
        incarnation: nodedb_types::Hlc,
    },

    /// Fenced CRDT apply.
    CrdtApplyFenced {
        collection: String,
        document_id: String,
        delta: Vec<u8>,
        peer_id: u64,
        /// Sync provenance; `None` for non-sync applies.
        provenance: Option<Vec<u8>>,
        /// Leader-admitted collection constraint fence.
        constraint_version_required: u64,
        /// Mandatory exact preview frontier.
        expected_frontier_digest: [u8; 32],
        /// See `ReplicatedWrite::CrdtApply::surrogate`.
        surrogate: u32,
        /// See `ReplicatedWrite::CrdtApply::valid_time`.
        valid_time: ValidTimeChange,
    },
    CrdtApplyAuthenticated {
        collection: String,
        document_id: String,
        delta: Vec<u8>,
        peer_id: u64,
        provenance: Option<Vec<u8>>,
        constraint_version_required: u64,
        expected_frontier_digest: Option<[u8; 32]>,
        auth_user_id: u64,
        auth_device_id: u64,
        auth_seq_no: u64,
        delta_signature: [u8; 32],
        signing_required: bool,
        /// See `ReplicatedWrite::CrdtApply::surrogate`.
        surrogate: u32,
        /// See `ReplicatedWrite::CrdtApply::valid_time`.
        valid_time: ValidTimeChange,
        /// See `CrdtOp::ApplyAuthenticated::interval_only`.
        interval_only: bool,
    },

    /// Tear down one vector index on every replica — counterpart of
    /// `SetVectorParams`.
    DropVectorIndex {
        collection: String,
        field_name: String,
    },

    /// Moves a materialized-sum balance on a TARGET row on a different vShard
    /// than the source write. A DELTA, not an absolute balance — every replica
    /// applies it once under exactly-once, LSN-ordered Raft apply, so it stays
    /// correct even if a follower reaches it from a different prior balance.
    ApplyBalanceDelta {
        /// TARGET collection, db-qualified.
        collection: String,
        /// Target row's storage key — hex-encoded surrogate.
        document_id: String,
        /// Target row's global identity.
        surrogate: u32,
        /// The balance column this delta moves.
        column: String,
        /// Signed amount as an exact decimal string (not `f64`, to keep the
        /// precision a balance total needs).
        delta: String,
        /// Binding's join column, for the typed not-found error on apply.
        join_column: String,
        /// Join value that resolved to `surrogate`.
        join_value: String,
        /// See `PointUpdate::declared_primary_key`, for the TARGET collection.
        declared_primary_key: Option<String>,
    },

    /// Resolved-row-set form of a columnar predicate `UPDATE` / `DELETE` on a
    /// write-policy collection. The Control Plane already resolved the rows
    /// and decided the policy against them, so every replica applies exactly
    /// these rows and evaluates nothing.
    ColumnarBulkDmlResolved {
        collection: String,
        is_update: bool,
        rows: Vec<ColumnarResolvedRow>,
        /// Sync provenance of a Lite delete frame, encoded as zerompk bytes.
        /// Every replica gates the delete on it. `None` for any other write.
        provenance: Option<Vec<u8>>,
    },

    /// Columnar or spatial `TRUNCATE`: every replica clears the collection's
    /// mutation engine, flushed segments, and R-tree entries. A bitemporal
    /// collection closes every current key with a tombstone at the ordinal
    /// the entry's leader stamps (`ReplicatedEntry::system_ordinal`) instead,
    /// unless `erase_history` is set. `restart_identity` is applied by the
    /// applying node's sequence store after the clear.
    ColumnarTruncate {
        collection: String,
        restart_identity: bool,
        /// See `ColumnarOp::Truncate::erase_history`.
        erase_history: bool,
        /// Sync provenance of a Lite truncate frame, encoded as zerompk
        /// bytes. Every replica gates the truncate on it.
        provenance: Option<Vec<u8>>,
    },

    /// Timeseries `TRUNCATE`: every replica clears the collection's memtable
    /// and on-disk partitions. `restart_identity` as above.
    TimeseriesTruncate {
        collection: String,
        restart_identity: bool,
    },

    /// A refresh cut of one continuous aggregate rooted at `collection`.
    /// Every replica flushes the collection's memtable at apply and folds
    /// the partitions present at that moment into the aggregate, so every
    /// replica folds the same rows.
    TimeseriesAggregateRefresh {
        collection: String,
        cut: nodedb_physical::physical_plan::RefreshCut,
    },

    /// Resolved form of a state-dependent KV write on a write-policy
    /// collection: mutations and reply, already decided, not an operation to
    /// re-derive. `mutations` can span two collections for `TransferItem`.
    KvResolvedWrite {
        mutations: Vec<KvResolvedMutationWire>,
        /// Statement reply decided at resolve time; every replica returns it
        /// unchanged rather than recomputing from moved-on state.
        response_payload: Vec<u8>,
        /// The instant the proposer stamped. Every replica judges each
        /// mutation's drift check, expiry included, at it, so every replica
        /// reaches one verdict.
        resolved_now_ms: u64,
    },

    /// Resolved form of a deferred document write (`PointUpdate`,
    /// `PointDelete`, `Upsert`, `BulkUpdate`, `BulkDelete`) on a write-policy
    /// collection: mutations and reply, already decided against the live
    /// writing identity, not a predicate a follower can re-judge.
    DocumentResolvedWrite {
        mutations: Vec<DocumentResolvedMutationWire>,
        /// Statement reply decided at resolve time; every replica returns it
        /// unchanged.
        response_payload: Vec<u8>,
    },

    /// Vector-primary `DELETE` on a collection with NO write policy. It
    /// names the rows it removes: a row predicate resolves on the proposer.
    VectorDirectDelete {
        collection: String,
        field: String,
        rows: Vec<Surrogate>,
        /// See `ReplicatedWrite::PointPut::returning`.
        returning: Option<Vec<u8>>,
        /// See `ReplicatedWrite::PointPut::rls_filters`.
        rls_filters: Vec<u8>,
    },

    /// Vector-primary `TRUNCATE`: every replica clears the collection's
    /// primary index and sidecar rows. `restart_identity` is applied by the
    /// applying node's sequence store after the clear.
    VectorDirectTruncate {
        collection: String,
        field: String,
        restart_identity: bool,
    },

    /// Vector-primary `UPDATE` on a collection with NO write policy — see
    /// [`ReplicatedWrite::VectorDirectDelete`]. The patch holds literals only.
    VectorDirectUpdate {
        collection: String,
        field: String,
        rows: Vec<Surrogate>,
        new_vector: Option<Vec<f32>>,
        payload_patch: Vec<(String, UpdateValue)>,
        quantization: VectorQuantization,
        storage_dtype: VectorStorageDtype,
        payload_indexes: Vec<(String, PayloadIndexKind)>,
        /// See `ReplicatedWrite::PointPut::returning`.
        returning: Option<Vec<u8>>,
        /// See `ReplicatedWrite::PointPut::rls_filters`.
        rls_filters: Vec<u8>,
    },

    /// Resolved form of a vector-primary `DELETE` / `UPDATE` /
    /// conflict-patching `UPSERT` on a write-policy collection: row
    /// mutations and reply, already decided against the live writing
    /// identity, not a predicate a follower can re-judge. Surrogates are
    /// the leader's; an `Upsert` mutation carries the key it binds to.
    VectorResolvedDirectWrite {
        collection: String,
        field: String,
        quantization: VectorQuantization,
        storage_dtype: VectorStorageDtype,
        payload_indexes: Vec<(String, PayloadIndexKind)>,
        mutations: Vec<VectorResolvedMutation>,
        /// Statement reply decided at resolve time; every replica returns it
        /// unchanged.
        response_payload: Vec<u8>,
    },
    /// A resolved autocommit `MERGE` apply pass (`DocumentOp::Merge` with
    /// `resolved_inserts` and `source_rows` set). Carries every input the
    /// Data Plane re-derives the classification from, so each replica applies
    /// the same arms in Raft order: the source rows shipped at resolve time,
    /// the pre-assigned NOT-MATCHED surrogates it verifies against
    /// (`OllpRetryRequired` on drift, no write), and the resolved
    /// materialized-sum targets. The write policy was decided on the proposing
    /// node over the resolved arms; decode stamps `decided_earlier_in_request()`.
    MergeApply {
        target_collection: String,
        /// The source relation the proposing node read. A replica never reads
        /// it: the join map builds from `source_rows`.
        source: RowSource,
        source_alias: String,
        target_join_col: String,
        source_join_col: String,
        clauses: Vec<MergeClauseOp>,
        /// See `PointPut::returning`.
        returning: Option<Vec<u8>>,
        /// See `DocumentOp::Merge::resolved_inserts`.
        resolved_inserts: Vec<(String, u32)>,
        /// See `DocumentOp::Merge::resolved_insert_identities`.
        resolved_insert_identities: Vec<(String, u32)>,
        /// See `DocumentOp::Merge::source_rows`.
        source_rows: Vec<Vec<u8>>,
        /// See `PointPut::rls_filters`.
        rls_filters: Vec<u8>,
        /// See `PointPut::resolved_sum_targets`.
        resolved_sum_targets: Vec<ReplicatedSumTarget>,
        /// See `PointUpdate::declared_primary_key`.
        declared_primary_key: Option<String>,
    },
    /// A resolved autocommit `UPDATE ... FROM` apply pass
    /// (`DocumentOp::UpdateFromJoin` with `source_rows` set). Same contract as
    /// `MergeApply`: the join map builds from the shipped rows on every
    /// replica, the policy was decided on the proposing node.
    UpdateFromJoinApply {
        target_collection: String,
        /// See `MergeApply::source`.
        source: RowSource,
        source_alias: String,
        target_join_col: String,
        source_join_col: String,
        updates: Vec<(String, UpdateValue)>,
        target_filters: Vec<u8>,
        /// See `PointPut::returning`.
        returning: Option<Vec<u8>>,
        /// See `DocumentOp::UpdateFromJoin::source_rows`.
        source_rows: Vec<Vec<u8>>,
        /// See `PointPut::rls_filters`.
        rls_filters: Vec<u8>,
        /// See `PointPut::resolved_sum_targets`.
        resolved_sum_targets: Vec<ReplicatedSumTarget>,
        /// See `PointUpdate::declared_primary_key`.
        declared_primary_key: Option<String>,
    },
    /// One committed transaction's resolved post-images for one vShard.
    ///
    /// Every replica, the proposer included, appends the body's redo to its
    /// own WAL and applies it through the WAL replay arms, in Raft log order.
    /// The record is resolved once, on the proposer; no replica re-derives
    /// it. A chunked body travels as the `RedoChunk` entries of its stream,
    /// and its final entry applies a marker that names them.
    TransactionRedo {
        body: RedoBody,
        /// Every collection the transaction wrote, for the collection write
        /// notes.
        collections: Vec<String>,
        event_source: ReplicatedEventSource,
        /// Which commit-boundary checks every replica's apply runs.
        origin: nodedb_physical::physical_plan::RedoOrigin,
        /// Set for a committed Calvin slice. The redo's `calvin_stamp` names
        /// its `(epoch, position)`, and the slice's scheduler holds its locks.
        calvin: Option<super::transaction_redo_wire::CalvinRedoMeta>,
        /// The ordinal every replica's apply validates the content's reads
        /// and the written keys at, before it installs. `None` for a
        /// transaction with no snapshot and no read.
        snapshot_ordinal: Option<i64>,
        /// Whether the transaction can add stored bytes, decided by its
        /// proposer from the buffered write plans. The leader's storage-quota
        /// gate reads it, so a delete-only transaction passes at any size.
        adds_storage: bool,
    },
    /// A backup's consistent cut through this group's log. It writes no
    /// data. Every entry before it applies before the backup snapshots, and
    /// every entry after it records a commit HLC above `hlc`, the backup's
    /// watermark, so a restore of that backup refuses it.
    CutBarrier {
        hlc: u64,
        /// The cluster restore point this cut takes, `0` for a backup's cut.
        /// Every replica that applies the barrier records the group's place
        /// at the point in its WAL.
        restore_point: u64,
        /// A database backup's capture request. The group's leader snapshots
        /// the request's tenants when it applies the first barrier of the
        /// request, before it applies the next entry.
        capture: Option<nodedb_physical::physical_plan::CutCaptureRequest>,
        /// Set on a mirror cut's barrier: the mark every mirror reads. Such a
        /// barrier raises no restore floor.
        mirror: Option<super::wire_shapes::MirrorBarrier>,
    },
    /// One message published to a durable topic whose home vShard is this
    /// entry's vShard. Every replica appends it to its topic log at apply, in
    /// Raft log order, so every replica assigns it the same sequence and
    /// position, and a consumer reads the topic from any replica.
    TopicPublish {
        topic: String,
        payload: String,
        /// Wall-clock milliseconds the proposer resolved. Every replica
        /// stores this value.
        event_time: u64,
        /// The committed transaction message this entry delivers. A topic
        /// appends one message per origin.
        origin: Option<crate::event::topic::types::PublishOrigin>,
    },
    /// Keys the leader of this entry's vShard binds to surrogates: the vShard
    /// is each key's collection home, the one place a key's surrogate is
    /// minted. Every replica binds them first-wins in Raft log order, so a
    /// bind and a write that carries the same key resolve alike on every
    /// replica, and the binding survives a change of leader.
    SurrogateBind {
        /// The bare catalog name of the collection every key belongs to.
        collection: String,
        /// Each key's pk bytes and candidate surrogate, in mint order.
        binds: Vec<(Vec<u8>, u32)>,
    },
    /// One chunk of a chunked redo's content. Every replica appends it to its
    /// WAL and holds it until the stream's final `TransactionRedo` entry.
    /// `len` is the byte length of the whole stream.
    RedoChunk {
        stream: RedoStreamId,
        index: u32,
        len: u64,
        bytes: Vec<u8>,
    },
    /// The proposer of `stream` gave up before its final entry. Every replica
    /// drops the stream's held chunks.
    RedoAbandon {
        stream: RedoStreamId,
    },
    /// The dependent-read barrier of Calvin txn `(epoch, position)` on this
    /// vShard waited past its timeout. The vShard's data-group leader
    /// proposes it. Every replica applies it in log order: a read result
    /// below it in the log counts, one above it does not. A barrier still
    /// missing a read result at this entry votes abort on every replica.
    CalvinReadTimeout {
        epoch: u64,
        position: u32,
        tenant_id: u64,
    },
    /// A mirror's mark in this group's log. Its envelope's stamp names the
    /// cut. Every replica's apply records that the group applied the cut, once
    /// every earlier entry of the group concluded.
    MirrorSeal {
        /// PROMOTE's barrier: it applies whatever its stamp's epoch, so a new
        /// applier that resumes PROMOTE finishes it.
        last: bool,
        /// The source's fully applied Calvin epochs through this cut. Every
        /// replica folds each into the mirror's ledger of its vShard.
        calvin_floors: Vec<super::wire_shapes::MirrorCalvinFloor>,
    },
    /// `PURGE TENANT` in one data group's log. Every replica of the group
    /// removes the entry's tenant's data on `vshards` at this log position.
    /// One entry goes to each group, so every write of a group lands wholly
    /// before or wholly after the purge on every replica.
    TenantPurge {
        /// Bare catalog name of every collection of the tenant.
        collections: Vec<String>,
        /// The vShards of this entry's group.
        vshards: Vec<u32>,
    },
    /// `CONVERT COLLECTION` in the collection's data-group log. Every replica
    /// re-encodes the rows at this log position and reads the same inputs, so
    /// every replica stores the same bytes. A write earlier in the log is
    /// rewritten. A later write encodes in the target mode.
    CollectionConvert {
        /// Bare catalog name.
        collection: String,
        target_type: String,
        /// The target strict columns as JSON. Empty for a schemaless target.
        schema_json: String,
        source_storage_mode: nodedb_physical::physical_plan::StorageMode,
        target_storage_mode: nodedb_physical::physical_plan::StorageMode,
        /// One more than the catalog row's conversion generation.
        generation: u64,
        /// The collection incarnation the conversion rewrites.
        incarnation: nodedb_types::Hlc,
    },
    /// One retention decision in one data group's log. The leader read the clock
    /// once and the entry carries the result, so every replica and every mirror
    /// drops the same rows at this log position. One entry goes to each group.
    RetentionDrop {
        op: super::retention_op::RetentionOp,
        /// The vShards of this entry's group.
        vshards: Vec<u32>,
    },
    /// A mirror bootstrap's aggregate state for the root `collection`. It
    /// follows every re-issued row of the root in the group's log. Each replica
    /// flushes the root at this position, counts every partition it holds as
    /// folded, and takes the image's buckets. The entry stays in the mirror's
    /// cluster: a source's tail never ships it.
    TimeseriesAggregateImage {
        /// The root, as the Data Plane stores it.
        collection: String,
        /// The encoded image. Its buckets count every row of the root.
        image: Vec<u8>,
    },
    /// The frozen `RETURNING` replies of a Calvin txn's slice on this
    /// vShard. Its data-group leader proposes it before its commit vote.
    /// Every replica stores the first copy, keyed by the txn, and the
    /// slice's install answers it.
    CalvinFrozenReply {
        reply: super::calvin_frozen_reply::CalvinFrozenReply,
    },
    /// The sequence changes the frozen `RETURNING` plans of Calvin txn
    /// `(epoch, position)` on `source_vshard` made, for the data group of a
    /// vShard whose evaluation follows them. The source's data-group leader
    /// proposes it once its frozen reply is stored, before its commit vote.
    /// Every replica folds it into the txn's barrier log in log order: a
    /// plan's first copy below the barrier's timeout entry counts.
    CalvinSequenceEffects {
        epoch: u64,
        position: u32,
        source_vshard: u32,
        tenant_id: u64,
        plans: Vec<super::calvin_frozen_reply::PlanSequenceEffects>,
    },
    /// Build a document secondary index from the rows every replica holds at
    /// this log position. Carries every field of `DocumentOp::BackfillIndex`.
    DocIndexBuild {
        collection: String,
        path: String,
        is_array: bool,
        unique: bool,
        case_insensitive: bool,
        predicate: Option<String>,
        owner: nodedb_physical::physical_plan::DocIndexOwner,
        fence: nodedb_physical::physical_plan::DocIndexFence,
    },
    /// Remove one owner of a document secondary index field at this log
    /// position. Carries every field of `DocumentOp::DropIndex`.
    DocIndexRetire {
        collection: String,
        field: String,
        owner: nodedb_physical::physical_plan::DocIndexOwner,
        fence: nodedb_physical::physical_plan::DocIndexFence,
    },
    /// A sync frame the proposer's Control Plane refused before any of it
    /// applied. Carries every field of `MetaOp::SyncRefuse`. Every replica
    /// consumes the frame's sequence at this log position, so the stream
    /// mark agrees on every replica.
    SyncRefuse {
        collection: String,
        provenance: nodedb_types::sync::wire::SyncProvenance,
        violation: nodedb_types::sync::violation::ViolationType,
    },
    /// Batch delete of CRDT document rows by key. Appended at the end of
    /// `ReplicatedWrite` to preserve existing enum discriminators.
    CrdtDocDeleteMany {
        collection: String,
        /// `(document_id, surrogate)`: `None` when the key is unbound.
        targets: Vec<(String, Option<u32>)>,
        /// See `ReplicatedWrite::PointPut::returning`.
        returning: Option<Vec<u8>>,
        /// See `ReplicatedWrite::PointPut::rls_filters`.
        rls_filters: Vec<u8>,
    },
}

#[cfg(test)]
mod tests {
    use super::super::replicated_entry::ReplicatedEntry;
    use super::*;

    #[test]
    fn constraint_change_roundtrip() {
        let entry = ReplicatedEntry::new(
            7,
            0,
            3,
            ReplicatedWrite::ConstraintChange {
                collection: "orders".into(),
                op: ConstraintChangeOp::Set,
                constraint_version: 9,
                constraints: vec![vec![1, 2, 3], vec![4, 5, 6]],
            },
        );
        let original_key = entry.idempotency_key;

        let bytes = entry.to_bytes();
        let decoded = ReplicatedEntry::from_bytes(&bytes).expect("decode failed");
        assert_eq!(decoded.tenant_id, 7);
        assert_eq!(decoded.vshard_id, 3);
        assert_eq!(decoded.idempotency_key, original_key);
        match decoded.write {
            ReplicatedWrite::ConstraintChange {
                collection,
                op,
                constraint_version,
                constraints,
            } => {
                assert_eq!(collection, "orders");
                assert_eq!(op, ConstraintChangeOp::Set);
                assert_eq!(constraint_version, 9);
                assert_eq!(constraints, vec![vec![1u8, 2, 3], vec![4u8, 5, 6]]);
            }
            other => panic!("expected ConstraintChange, got {other:?}"),
        }
    }

    #[test]
    fn constraint_change_encoding_is_deterministic() {
        let write = ReplicatedWrite::ConstraintChange {
            collection: "orders".into(),
            op: ConstraintChangeOp::Drop,
            constraint_version: 4,
            constraints: vec![vec![1, 2, 3], vec![4, 5, 6]],
        };
        let a = zerompk::to_msgpack_vec(&write).expect("encode a failed");
        let b = zerompk::to_msgpack_vec(&write).expect("encode b failed");
        assert_eq!(
            a, b,
            "encoding the same ConstraintChange must be byte-identical"
        );
    }

    #[test]
    fn all_write_variants_serialize() {
        let writes = vec![
            ReplicatedWrite::PointPut {
                collection: "c".into(),
                document_id: "d".into(),
                value: vec![1, 2, 3],
                surrogate: 1,
                resolved_sum_targets: vec![ReplicatedSumTarget {
                    target_collection: "accounts".into(),
                    join_value: "acc-1".into(),
                    surrogate: 4242,
                }],
                returning: None,
                rls_filters: Vec::new(),
                rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
                valid_time: ValidTimeChange {
                    from_ms: Some(100),
                    until_ms: Some(200),
                },
            },
            ReplicatedWrite::PointDelete {
                collection: "c".into(),
                document_id: "d".into(),
                surrogate: Some(1),
                resolved_sum_targets: Vec::new(),
                returning: None,
                rls_filters: Vec::new(),
            },
            ReplicatedWrite::VectorInsert {
                collection: "v".into(),
                vector: vec![1.0, 2.0, 3.0],
                dim: 3,
                field_name: "embedding".into(),
                surrogate: 7,
                pk_bytes: Some(b"doc-1".to_vec()),
                provenance: None,
            },
            ReplicatedWrite::CrdtApply {
                collection: "c".into(),
                document_id: "d".into(),
                delta: vec![0xAB],
                peer_id: 7,
                provenance: None,
                constraint_version_required: 0,
                surrogate: 5,
                valid_time: ValidTimeChange::default(),
            },
            ReplicatedWrite::CrdtApplyFenced {
                collection: "c".into(),
                document_id: "d".into(),
                delta: vec![0xAC],
                peer_id: 8,
                provenance: None,
                constraint_version_required: 1,
                expected_frontier_digest: [1; 32],
                surrogate: 6,
                valid_time: ValidTimeChange {
                    from_ms: Some(100),
                    until_ms: Some(200),
                },
            },
            ReplicatedWrite::EdgePut {
                collection: "col".into(),
                src_id: "a".into(),
                label: "knows".into(),
                dst_id: "b".into(),
                properties: vec![],
                src_surrogate: 10,
                dst_surrogate: 20,
                valid_from_ms: Some(5),
                valid_until_ms: Some(9),
            },
            ReplicatedWrite::EdgeDelete {
                collection: "col".into(),
                src_id: "a".into(),
                label: "knows".into(),
                dst_id: "b".into(),
                src_surrogate: 10,
                dst_surrogate: 20,
            },
            ReplicatedWrite::ArrayOp {
                array: "genome".into(),
                op_bytes: vec![0xde, 0xad],
                cell_surrogate: Some(12),
                schema_hlc_bytes: [0u8; 18],
                provenance: None,
                incarnation: nodedb_types::Hlc::new(5, 0),
            },
            ReplicatedWrite::ArraySchema {
                array: "genome".into(),
                snapshot_payload: vec![0xbe, 0xef],
                schema_hlc_bytes: [1u8; 18],
            },
            ReplicatedWrite::ConstraintChange {
                collection: "orders".into(),
                op: ConstraintChangeOp::Set,
                constraint_version: 1,
                constraints: vec![vec![1, 2, 3]],
            },
            ReplicatedWrite::RedoChunk {
                stream: RedoStreamId::Session {
                    vshard: 0,
                    idempotency_key: 9,
                },
                index: 0,
                len: 3,
                bytes: vec![1, 2, 3],
            },
            ReplicatedWrite::RedoAbandon {
                stream: RedoStreamId::Calvin {
                    vshard: 0,
                    epoch: 4,
                    position: 1,
                    attempt: 0,
                },
            },
            ReplicatedWrite::TenantPurge {
                collections: vec!["orders".into()],
                vshards: vec![0, 1],
            },
            ReplicatedWrite::CollectionConvert {
                collection: "orders".into(),
                target_type: "document_schemaless".into(),
                schema_json: String::new(),
                source_storage_mode: nodedb_physical::physical_plan::StorageMode::Schemaless,
                target_storage_mode: nodedb_physical::physical_plan::StorageMode::Schemaless,
                generation: 1,
                incarnation: nodedb_types::Hlc::new(7, 0),
            },
            ReplicatedWrite::RetentionDrop {
                op: super::super::retention_op::RetentionOp::TimeseriesPartitions {
                    collection: "metrics".into(),
                    max_age_ms: 60_000,
                    decided_ms: 1_700_000_000_000,
                },
                vshards: vec![0, 1],
            },
            ReplicatedWrite::TimeseriesAggregateImage {
                collection: "metrics".into(),
                image: vec![1, 2, 3],
            },
            ReplicatedWrite::CalvinFrozenReply {
                reply: super::super::calvin_frozen_reply::CalvinFrozenReply {
                    epoch: 2,
                    position: 1,
                    vshard: 0,
                    plans: Vec::new(),
                },
            },
            ReplicatedWrite::CalvinSequenceEffects {
                epoch: 2,
                position: 1,
                source_vshard: 3,
                tenant_id: 1,
                plans: vec![super::super::calvin_frozen_reply::PlanSequenceEffects {
                    plan_index: 0,
                    effects: vec![
                        super::super::calvin_frozen_reply::FrozenSequenceEffect::Nextval {
                            name: "s".into(),
                            value: 4,
                        },
                    ],
                    refused: false,
                }],
            },
            ReplicatedWrite::DocIndexBuild {
                collection: "users".into(),
                path: "$.email".into(),
                is_array: false,
                unique: true,
                case_insensitive: true,
                predicate: Some("active = true".into()),
                owner: nodedb_physical::physical_plan::DocIndexOwner::Named("by_email".into()),
                fence: nodedb_physical::physical_plan::DocIndexFence::default(),
            },
            ReplicatedWrite::DocIndexRetire {
                collection: "users".into(),
                field: "$.email".into(),
                owner: nodedb_physical::physical_plan::DocIndexOwner::Declared,
                fence: nodedb_physical::physical_plan::DocIndexFence::default(),
            },
            ReplicatedWrite::SyncRefuse {
                collection: "orders".into(),
                provenance: nodedb_types::sync::wire::SyncProvenance {
                    producer_id: 9,
                    epoch: 2,
                    stream_id: 4,
                    seq: 11,
                },
                violation: nodedb_types::sync::violation::ViolationType::PermissionDenied,
            },
            ReplicatedWrite::CrdtDocDeleteMany {
                collection: "docs".into(),
                targets: vec![("d1".into(), Some(1)), ("ghost".into(), None)],
                returning: None,
                rls_filters: Vec::new(),
            },
        ];

        for write in writes {
            let entry = ReplicatedEntry::new(1, 0, 0, write);
            let bytes = entry.to_bytes();
            let decoded = ReplicatedEntry::from_bytes(&bytes);
            assert!(decoded.is_some(), "failed to roundtrip: {entry:?}");
        }
    }
}
