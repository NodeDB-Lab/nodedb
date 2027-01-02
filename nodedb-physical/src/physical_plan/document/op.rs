// SPDX-License-Identifier: Apache-2.0

use nodedb_types::{
    QualifiedCollection, RlsWriteCheck, Surrogate, SurrogateBitmap, SystemTimeScope,
};

use super::index_owner::{DocIndexFence, DocIndexOwner};
use super::index_probe::IndexProbe;
use super::merge_types::MergeClauseOp;
use super::ollp_edge::OllpPredictedEdge;
use super::row_source::RowSource;
use super::sum_target::ResolvedSumTarget;
use super::timeseries_schema::TimeseriesSchema;
use super::types::{EnforcementOptions, RegisteredIndex, ReturningSpec, StorageMode, UpdateValue};
use super::valid_time::{ValidTimeBounds, ValidTimeChange};

fn default_true() -> bool {
    true
}

/// Document engine physical operations (schemaless + strict + DML).
#[derive(
    Debug,
    Clone,
    PartialEq,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub enum DocumentOp {
    /// Point lookup by document ID.
    PointGet {
        collection: QualifiedCollection,
        document_id: String,
        /// Catalog-bound identity for `(collection, document_id)`. Hex-encoded
        /// by the handler for the substrate row key — user-PK strings are
        /// never used for storage addressing here. `None` when the key is
        /// unbound in this database: the read matches no row here, and a
        /// clone reads through to its source.
        surrogate: Option<Surrogate>,
        /// Raw primary-key bytes, for follower-side WAL decode to re-derive
        /// the surrogate via the catalog rev table.
        pk_bytes: Vec<u8>,
        /// RLS post-fetch filters (serialized `Vec<ScanFilter>`). Denial
        /// returns `NOT_FOUND`, never a distinguishable error (no info leak).
        rls_filters: Vec<u8>,
        /// System-time selection. `Current` = current state. Honored only by
        /// bitemporal collections; the planner rejects temporal point-gets on
        /// non-bitemporal collections. `AllVersions` is rejected for point-gets.
        system_time: SystemTimeScope,
        /// `FOR VALID_TIME CONTAINS <ms>` filter.
        valid_at_ms: Option<i64>,
        /// When `true`, the Data Plane returns `(version, body)` so the
        /// Control Plane can populate `NativeResponse::version`.
        #[serde(default)]
        include_version: bool,
    },

    /// Point write: insert/update a document.
    ///
    /// This variant is unconditional-overwrite (upsert semantics). Use
    /// [`DocumentOp::PointInsert`] for SQL `INSERT` where duplicate PKs must
    /// raise `unique_violation`.
    PointPut {
        collection: QualifiedCollection,
        document_id: String,
        value: Vec<u8>,
        /// Catalog-bound identity for `(collection, document_id)`.
        /// Hex-encoded by the handler to compute the substrate row key.
        surrogate: Surrogate,
        /// Raw primary-key bytes, used by follower-side WAL decode to
        /// re-derive the surrogate via the catalog rev table.
        pk_bytes: Vec<u8>,
        /// When `Some`, return the STORED post-image, per spec (generated
        /// columns evaluated, `_rowid` injected). Never the submitted body —
        /// an echo would report the request, not what landed.
        #[serde(default)]
        returning: Option<ReturningSpec>,
        /// Read filters bounding `returning` to what a `SELECT` by the same
        /// principal would show. See `PointDelete::rls_filters`.
        #[serde(default)]
        rls_filters: Vec<u8>,
        /// Write policy evaluated against the materialized stored row.
        rls_write_check: RlsWriteCheck,
        /// `(target collection, join-key value)` → target row surrogate,
        /// resolved by the Control Plane at plan time (Data Plane has no
        /// PK→surrogate map). Keyed on the pair: one source can drive two
        /// bindings on the same join column.
        #[serde(default)]
        resolved_sum_targets: Vec<ResolvedSumTarget>,
        /// The valid-time change the put makes to the stored version. The
        /// default keeps the stored interval. A new row then stores all time.
        #[serde(default)]
        valid_time: ValidTimeChange,
        /// Optional optimistic CAS precondition (`sys_from` ordinal). When
        /// `Some(expected)`, the write applies only if the current live row's
        /// `sys_from == expected`; otherwise the write aborts cleanly with
        /// `rows_affected = 0` and no storage or WAL mutation.
        #[serde(default)]
        expected_version: Option<u64>,
    },

    /// Point insert: write one document, fail on duplicate primary key
    /// unless `if_absent` (silent skip on conflict).
    ///
    /// Separate from [`DocumentOp::PointPut`]: the insert must probe
    /// `document_id` existence inside the same write txn.
    PointInsert {
        collection: QualifiedCollection,
        document_id: String,
        value: Vec<u8>,
        if_absent: bool,
        /// Stable cross-engine identity assigned by the CP-side
        /// `SurrogateAssigner` from `(collection, document_id_bytes)`.
        /// Never `Surrogate::ZERO`: a put that carries it is refused.
        surrogate: Surrogate,
        /// When `Some`, return the STORED post-image of the inserted row
        /// projected per spec — see `PointPut::returning`. A conflict skipped
        /// by `if_absent` inserts nothing and therefore returns no row.
        #[serde(default)]
        returning: Option<ReturningSpec>,
        /// Read filters gating the rows `returning` emits — see
        /// `PointDelete::rls_filters`.
        #[serde(default)]
        rls_filters: Vec<u8>,
        /// Write policy evaluated against the materialized stored row.
        rls_write_check: RlsWriteCheck,
        /// See `PointPut::resolved_sum_targets`.
        #[serde(default)]
        resolved_sum_targets: Vec<ResolvedSumTarget>,
        /// Sum-binding TARGET collections this write must not apply its own
        /// delta for — the Control Plane appended a separate
        /// [`ApplyBalanceDelta`](DocumentOp::ApplyBalanceDelta) task homed on
        /// each target's vShard instead. Empty when targets are co-resident
        /// or the collection has no binding.
        #[serde(default)]
        deferred_sum_targets: Vec<String>,
        /// The valid interval the inserted version takes. All time unless
        /// the statement names `_ts_valid_from` / `_ts_valid_until`.
        #[serde(default)]
        valid_time: ValidTimeBounds,
    },

    /// Point delete: remove a document.
    PointDelete {
        collection: QualifiedCollection,
        document_id: String,
        /// Catalog-bound identity for `(collection, document_id)`. The
        /// handler hex-encodes this for the substrate row key. `None` when
        /// the key is unbound in this database: the delete matches no row
        /// here, and a clone resolves it against its source.
        surrogate: Option<Surrogate>,
        /// Raw primary-key bytes for follower WAL decode rebind.
        pk_bytes: Vec<u8>,
        /// When `Some`, return the pre-deletion document projected per spec.
        #[serde(default)]
        returning: Option<ReturningSpec>,
        /// Read filters bounding `returning` to what a `SELECT` by the same
        /// principal would show.
        #[serde(default)]
        rls_filters: Vec<u8>,
        /// Write policy gating the persist against the row's pre-image (this
        /// op has no post-image), or the reason none applies. Fails the whole
        /// statement with `RejectedAuthz` — never a silent skip. Separate slot
        /// from `rls_filters`, which is the read-side redaction gate.
        rls_write_check: RlsWriteCheck,
        /// See `PointPut::resolved_sum_targets`.
        #[serde(default)]
        resolved_sum_targets: Vec<ResolvedSumTarget>,
    },

    /// Point update: read-modify-write with field-level changes.
    PointUpdate {
        collection: QualifiedCollection,
        document_id: String,
        /// Catalog-bound identity for `(collection, document_id)`. The
        /// handler hex-encodes this for the substrate row key. `None` when
        /// the key is unbound in this database: the update matches no row
        /// here, and a clone copies the source row up first.
        surrogate: Option<Surrogate>,
        /// Raw primary-key bytes for follower WAL decode rebind.
        pk_bytes: Vec<u8>,
        /// Field name → assignment RHS (literal bytes or row-scope expression).
        updates: Vec<(String, UpdateValue)>,
        /// When `Some`, return the post-update document projected per spec.
        #[serde(default)]
        returning: Option<ReturningSpec>,
        /// Read filters gating `returning` — see `PointDelete::rls_filters`.
        #[serde(default)]
        rls_filters: Vec<u8>,
        /// Write policy gating the persist against the post-update image, or
        /// the reason none applies — see `PointDelete::rls_write_check`.
        rls_write_check: RlsWriteCheck,
        /// See `PointPut::resolved_sum_targets`.
        #[serde(default)]
        resolved_sum_targets: Vec<ResolvedSumTarget>,
        /// The collection's declared `PRIMARY KEY` column, `Some` only for a
        /// schemaless collection. The Data Plane refuses a post-image whose
        /// value at this field is absent or JSON null.
        #[serde(default)]
        declared_primary_key: Option<String>,
        /// The valid-time change of the SET clause. The new version keeps
        /// the replaced version's interval except for the bounds it names.
        #[serde(default)]
        valid_time: ValidTimeChange,
    },

    /// Full collection scan with filtering, sorting, and pagination.
    Scan {
        collection: QualifiedCollection,
        limit: usize,
        offset: usize,
        sort_keys: Vec<crate::physical_plan::SortKeySpec>,
        /// Filter predicates serialized as JSON.
        filters: Vec<u8>,
        /// Row-level security and permission-tree read filters (serialized
        /// `Vec<ScanFilter>`), evaluated fail-closed before `filters`.
        #[serde(default)]
        rls_filters: Vec<u8>,
        distinct: bool,
        projection: Vec<String>,
        /// Serialized `Vec<ComputedColumn>`.
        computed_columns: Vec<u8>,
        /// Serialized `Vec<WindowFuncSpec>`.
        window_functions: Vec<u8>,
        /// `Current` / `AsOf(ms)` / `AllVersions` (audit log, ascending).
        /// Honored only on bitemporal collections; the planner rejects
        /// temporal scans on non-bitemporal ones at SQL plan time.
        system_time: SystemTimeScope,
        /// `FOR VALID_TIME CONTAINS <ms>` filter. `None` = no filter.
        valid_at_ms: Option<i64>,
        /// Optional surrogate prefilter injected by a cross-engine sub-plan.
        /// When present, the scan skips rows whose surrogate is absent from
        /// this bitmap. `None` = no prefilter; full collection is scanned.
        #[serde(default)]
        prefilter: Option<SurrogateBitmap>,
    },

    /// Batch insert documents in a single redb transaction.
    ///
    /// Every row is judged as a `PointInsert` judges it: a key already
    /// stored, or one the page names twice, is refused with a `unique`
    /// violation (23505) and the page writes nothing. With `if_absent` a
    /// stored key skips its row instead, as `ON CONFLICT DO NOTHING` does.
    BatchInsert {
        collection: QualifiedCollection,
        /// (document_id, value_bytes) pairs.
        documents: Vec<(String, Vec<u8>)>,
        /// `INSERT ... ON CONFLICT DO NOTHING`: a row whose key is already
        /// stored is skipped, not refused. See `PointInsert::if_absent`.
        #[serde(default)]
        if_absent: bool,
        /// Per-row surrogates, parallel to `documents`: one bound surrogate
        /// per row. A batch with a `Surrogate::ZERO` entry is refused before
        /// any row is written.
        surrogates: Vec<nodedb_types::Surrogate>,
        /// When `Some`, return one row per inserted document — the STORED
        /// post-image of each, in `documents` order — projected per spec.
        /// See `PointPut::returning`.
        #[serde(default)]
        returning: Option<ReturningSpec>,
        /// Read filters gating the rows `returning` emits — see
        /// `PointDelete::rls_filters`.
        #[serde(default)]
        rls_filters: Vec<u8>,
        /// Write policy evaluated against every materialized stored row.
        rls_write_check: RlsWriteCheck,
        /// See `PointPut::resolved_sum_targets`. One entry per distinct pair
        /// across `documents`.
        #[serde(default)]
        resolved_sum_targets: Vec<ResolvedSumTarget>,
        /// See `PointInsert::deferred_sum_targets`.
        #[serde(default)]
        deferred_sum_targets: Vec<String>,
        /// The valid interval of each row, parallel to `documents`. A page
        /// whose intervals do not cover every row is refused.
        valid_times: Vec<ValidTimeBounds>,
    },

    /// Range scan on a sparse/metadata index.
    RangeScan {
        collection: QualifiedCollection,
        field: String,
        lower: Option<Vec<u8>>,
        upper: Option<Vec<u8>>,
        limit: usize,
        /// RLS filters applied post-fetch (no pushdown slot in storage) —
        /// same shape `KvOp::Get` and `DocumentOp::PointGet` use.
        #[serde(default)]
        rls_filters: Vec<u8>,
        /// Each row's envelope also names the stored valid interval of the
        /// row's current version: `{id, data, valid_from_ms,
        /// valid_until_ms}`. A sync snapshot sets it, because a row body
        /// holds no interval.
        #[serde(default)]
        with_valid_time: bool,
        /// Whether `lower` is inclusive (`>=`). Defaults to `true` for the
        /// native half-open `[lower, upper)` contract.
        #[serde(default = "default_true")]
        lower_inclusive: bool,
        /// Whether `upper` is inclusive (`<=`). Defaults to `false` for the
        /// native half-open `[lower, upper)` contract.
        #[serde(default)]
        upper_inclusive: bool,
        /// Scan direction: `true` = ascending, `false` = descending.
        #[serde(default = "default_true")]
        ascending: bool,
        /// True when `lower`/`upper` use the v2 order-preserving index codec
        /// (`value_codec.rs`) emitted by SQL `RangeScan`; false for legacy
        /// native `RANGE` raw UTF-8 lexical scans.
        #[serde(default)]
        codec_encoded: bool,
        /// Residual MessagePack `Vec<ScanFilter>` evaluated per candidate row.
        #[serde(default)]
        filters: Vec<u8>,
        /// Number of matching rows to skip before collecting `limit` rows.
        #[serde(default)]
        offset: usize,
        /// System-time ordinal cutoff (`None` = current state).
        #[serde(default)]
        sys_cutoff: Option<i64>,
        /// Optional output projection column names (empty = full row).
        #[serde(default)]
        projection: Vec<String>,
    },

    /// Register collection with secondary indexes and storage mode (DDL).
    Register {
        collection: QualifiedCollection,
        /// Full secondary-index specs (name, path, unique, case_insensitive,
        /// state). Replaces the old `Vec<String>` path-only payload so the
        /// write handler can enforce UNIQUE and skip Building indexes.
        indexes: Vec<RegisteredIndex>,
        crdt_enabled: bool,
        /// Storage encoding mode. Determines how documents are serialized.
        storage_mode: StorageMode,
        /// Collection enforcement options propagated from catalog (boxed to reduce enum size).
        enforcement: Box<EnforcementOptions>,
        /// Bitemporal storage: every write becomes a new version keyed by
        /// `system_from_ms`; reads use the versioned table and Ceiling
        /// resolver.
        bitemporal: bool,
        /// Durable CRDT conflict policy (JSON `CollectionPolicy`). `Some`
        /// rehydrates the per-core `PolicyRegistry` on reboot so `ALTER
        /// COLLECTION ... SET ON CONFLICT` survives a restart; `None` falls
        /// back to `CollectionPolicy::ephemeral()`.
        conflict_policy: Option<String>,
        /// Declared columns + `TIME_KEY` for a timeseries collection.
        /// `Some` only for `engine='timeseries'`; the Data Plane builds the
        /// memtable schema from this instead of inferring from ingest.
        timeseries: Option<Box<TimeseriesSchema>>,
        /// Vector-primary access-path config, `Some` only for
        /// `WITH (primary='vector')`. Both plain and vector-primary rows are
        /// legal MessagePack maps — this is the only way to tell them apart.
        vector_primary: Option<Box<nodedb_types::VectorPrimaryConfig>>,
        /// Declared `VECTOR(n)` columns of a schemaless collection, as
        /// `(column, n)`. A document write indexes each one into its
        /// field's vector index, as a strict schema's vector columns are.
        /// Empty for every other collection.
        vector_fields: Vec<(String, usize)>,
        /// Declared numeric columns of a schemaless or KV collection. Every
        /// value a write stores under one of them is re-typed to it. Empty
        /// for every other collection.
        declared_columns: Vec<super::declared_column::DeclaredColumn>,
        /// The collection's declared key column, per
        /// `nodedb_types::declared_key`. `None` when rows key by the implicit
        /// `id` or `_rowid`. A row read from the sparse store renders its
        /// identity under this column, else under `id`, and only when the
        /// row lacks that column.
        declared_key: Option<String>,
        /// The top-level fields the full-text inverted index holds. A write
        /// indexes the fields of every building or ready full-text index. A
        /// read runs only against the fields of a ready one. Empty means a
        /// write touches no inverted-index state.
        #[serde(default)]
        text_fields: super::text_field_set::TextFieldSet,
        /// The collection's incarnation in the catalog: the stamp of the
        /// create a drop and a same-name create replace. The collection's
        /// CRDT document mints its Loro operations under a peer id derived
        /// from it, so a re-created collection never reuses an operation id
        /// of the dropped one. `Hlc::ZERO` when the catalog holds none.
        #[serde(default)]
        incarnation: nodedb_types::Hlc,
        /// Content digest of the validate-relevant config this Register
        /// installs. The core stores it on the collection's config.
        digest: u64,
        /// Every column `ALTER ... ADD COLUMN` added to a columnar,
        /// timeseries or spatial collection, with its `added_at_version` and
        /// backfill. A core widens the collection's live engine with each
        /// one it lacks. Empty for every other collection.
        #[serde(default)]
        added_columns: Vec<nodedb_types::columnar::ColumnDef>,
        /// Columns an open transaction added and has not committed, with the
        /// transaction that owns them. `None` outside an open transaction.
        #[serde(default)]
        pending: Option<super::pending_columns::PendingColumns>,
    },

    /// Register multiple collections in a single cross-core barrier message
    /// (DDL). Executed in order on each core; fails closed on the first error.
    RegisterBatch(Vec<super::register_spec::DocumentRegisterSpec>),

    /// Lookup documents by secondary index value.
    IndexLookup {
        collection: QualifiedCollection,
        path: String,
        value: String,
        /// The cut the lookup reads: the scope of the read it feeds. A
        /// prefilter of a search at a cut names the rows the index holds
        /// there. A current read and a transaction snapshot read merge the
        /// transaction's staged rows. The handler refuses `AllVersions`.
        system_time: nodedb_types::SystemTimeScope,
    },

    /// Fetch full document rows via a secondary index, for a SELECT with an
    /// equality predicate on an indexed field.
    ///
    /// `filters` is the residual predicate left after the indexed equality,
    /// applied to every fetched body. `sort_keys` order the rows that pass it,
    /// before `offset` and `limit` apply. Window functions fall back to a full
    /// scan upstream — never reach this variant.
    IndexedFetch {
        collection: QualifiedCollection,
        /// Indexed field path (e.g. `$.email`).
        path: String,
        /// Equality lookup value. COLLATE NOCASE rewrites normalize to
        /// lowercase before emission, so the handler does not need to.
        value: String,
        /// Distinct non-NULL lookup values for multi-key `IN`, `= ANY`, or
        /// same-column `OR` lookups (`#797`). Empty for single-key lookups.
        #[serde(default)]
        values: Vec<String>,
        /// Further indexed equalities of the same WHERE. The handler keeps
        /// the ids every index holds before it decodes a body. Each equality
        /// also stays in `filters`.
        also: Vec<IndexProbe>,
        /// Remaining post-filters (serialized `Vec<ScanFilter>`).
        filters: Vec<u8>,
        /// Row-level security and permission-tree read filters (serialized
        /// `Vec<ScanFilter>`), evaluated fail-closed before `filters`.
        #[serde(default)]
        rls_filters: Vec<u8>,
        /// Column names to include in each row (empty = all fields).
        projection: Vec<String>,
        limit: usize,
        offset: usize,
        /// ORDER BY terms. Empty returns rows in index order.
        sort_keys: Vec<crate::physical_plan::SortKeySpec>,
        /// System-time scope on a bitemporal collection: `Current` reads the
        /// current state, and a point-in-time scope reads at its cut. The
        /// versioned index answers at the cut and each row is read at its
        /// version as of the cut. The index holds no valid time and no
        /// history listing, so a valid-time or all-versions read never plans
        /// this variant, and the handler refuses `AllVersions`.
        system_time: nodedb_types::SystemTimeScope,
    },

    /// Remove one owner from a secondary index field. The field's entries
    /// go when no owner is left.
    DropIndex {
        collection: QualifiedCollection,
        field: String,
        owner: DocIndexOwner,
        /// The descriptor the retire derives from.
        fence: DocIndexFence,
    },

    /// Backfill a secondary index from existing rows (CREATE INDEX on a
    /// non-empty collection). Runs as one write transaction so the index is
    /// consistent when the Ready flip commits.
    BackfillIndex {
        collection: QualifiedCollection,
        /// JSON-path-like field (e.g. `$.email`).
        path: String,
        is_array: bool,
        unique: bool,
        case_insensitive: bool,
        /// Partial-index predicate (raw SQL text of the `WHERE` body)
        /// or `None` for full indexes. Rows where the predicate is
        /// false are skipped — not indexed, not UNIQUE-checked.
        #[serde(default)]
        predicate: Option<String>,
        /// The index or declared field the build adds to the path.
        owner: DocIndexOwner,
        /// The descriptor the build derives from.
        fence: DocIndexFence,
    },

    /// Truncate: delete ALL documents in a collection.
    /// If `restart_identity` is true, sequences attached to this collection's
    /// fields are reset to their start value after truncation.
    Truncate {
        collection: QualifiedCollection,
        restart_identity: bool,
        /// Sum-binding targets from a Control-Plane recon scan of the rows
        /// this statement removes. The Data-Plane leader re-derives the
        /// actual set and returns `ErrorCode::OllpRetryRequired` on
        /// divergence, before writing.
        #[serde(default)]
        resolved_sum_targets: Vec<ResolvedSumTarget>,
        /// See `PointUpdate::declared_primary_key`. Names the column each
        /// removed row's identity is read from for its event and redo entry.
        #[serde(default)]
        declared_primary_key: Option<String>,
    },

    /// Estimate count via HLL cardinality stats.
    EstimateCount {
        collection: QualifiedCollection,
        field: String,
    },

    /// INSERT ... SELECT: copy the rows of a source relation into the target.
    /// The Control Plane orchestrates it: it reads `source`, gives each row
    /// a fresh target surrogate, and writes the rows. It never reaches the
    /// Data Plane as itself.
    InsertSelect {
        target_collection: QualifiedCollection,
        source: RowSource,
        /// When `Some`, answer the STORED image of every copied row, in copy
        /// order.
        returning: Option<ReturningSpec>,
        /// The target's read policy, which gates the rows `returning`
        /// answers. See `PointDelete::rls_filters`.
        rls_filters: Vec<u8>,
    },

    /// Upsert: insert or merge. When `on_conflict_updates` is non-empty,
    /// the conflict branch evaluates those assignments against the
    /// *existing* document instead of merging the inserted value —
    /// the `INSERT ... ON CONFLICT DO UPDATE SET ...` path.
    Upsert {
        collection: QualifiedCollection,
        document_id: String,
        value: Vec<u8>,
        on_conflict_updates: Vec<(String, UpdateValue)>,
        /// Stable cross-engine identity assigned by the CP-side
        /// `SurrogateAssigner`. Never `Surrogate::ZERO`: an upsert that
        /// carries it is refused.
        surrogate: Surrogate,
        /// Write policy gating the persist against whichever body actually
        /// lands: the insert body when absent, the merged/conflict-updated
        /// row when present — see `PointDelete::rls_write_check`.
        rls_write_check: RlsWriteCheck,
        /// When `Some`, return the STORED post-image: merged row on conflict,
        /// inserted row otherwise. Never the submitted body.
        #[serde(default)]
        returning: Option<ReturningSpec>,
        /// See `PointDelete::rls_filters`.
        #[serde(default)]
        rls_filters: Vec<u8>,
        /// See `PointPut::resolved_sum_targets`.
        #[serde(default)]
        resolved_sum_targets: Vec<ResolvedSumTarget>,
        /// The valid interval the row names. An absent key stores it, or
        /// all time when `None`. A plain-merge conflict replaces the stored
        /// interval with it, or keeps the stored interval when `None`.
        #[serde(default)]
        valid_time: Option<ValidTimeBounds>,
        /// The valid-time change of `DO UPDATE SET`. A conflict that runs
        /// assignments applies it to the stored interval. A change that sets
        /// a bound makes the conflict run assignments, even with none in
        /// `on_conflict_updates`.
        #[serde(default)]
        on_conflict_valid_time: ValidTimeChange,
    },

    /// Multi-row `UPSERT` / `INSERT ... ON CONFLICT DO UPDATE`: every row of
    /// one statement, applied as one page in one redb transaction.
    ///
    /// Each row is judged as an `Upsert` judges it: an absent key stores the
    /// row, a stored key stores the merge. A key the page names twice merges
    /// into the body its earlier row stored. Any row's refusal leaves the
    /// whole page unwritten. Inside a transaction the page expands into one
    /// `Upsert` per row.
    BatchUpsert {
        collection: QualifiedCollection,
        /// `(document_id, value_bytes)` pairs, in statement order.
        documents: Vec<(String, Vec<u8>)>,
        /// Per-row surrogates, parallel to `documents`. Never
        /// `Surrogate::ZERO`: a page that carries one is refused.
        surrogates: Vec<Surrogate>,
        /// See `Upsert::on_conflict_updates`. One clause for every row.
        on_conflict_updates: Vec<(String, UpdateValue)>,
        /// See `Upsert::rls_write_check`. Decided against each row's body
        /// that persists.
        rls_write_check: RlsWriteCheck,
        /// When `Some`, return one row per row of the page — the STORED
        /// post-image of each, in `documents` order.
        #[serde(default)]
        returning: Option<ReturningSpec>,
        /// See `PointDelete::rls_filters`.
        #[serde(default)]
        rls_filters: Vec<u8>,
        /// See `PointPut::resolved_sum_targets`. One entry per distinct pair
        /// across `documents`.
        #[serde(default)]
        resolved_sum_targets: Vec<ResolvedSumTarget>,
        /// See `Upsert::valid_time`, one per row, parallel to `documents`.
        /// A page whose intervals do not cover every row is refused.
        valid_times: Vec<Option<ValidTimeBounds>>,
        /// See `Upsert::on_conflict_valid_time`. One change for every row.
        #[serde(default)]
        on_conflict_valid_time: ValidTimeChange,
    },

    /// Update target rows matched by a join with a source relation: build a
    /// merged doc per matching target row (source fields qualified
    /// `<alias>.<field>`), evaluate `updates`, write back.
    UpdateFromJoin {
        target_collection: QualifiedCollection,
        /// The source relation. The Control Plane reads it and ships its rows
        /// in `source_rows`; the Data Plane never reads it.
        source: RowSource,
        /// Qualifier used for source columns in assignment expressions.
        source_alias: String,
        /// Field in the target used for the equi-join.
        target_join_col: String,
        /// Field in the source used for the equi-join.
        source_join_col: String,
        /// SET field assignments; RHS expressions reference the merged document.
        updates: Vec<(String, UpdateValue)>,
        /// Additional WHERE predicates applying only to the target (msgpack).
        target_filters: Vec<u8>,
        #[serde(default)]
        returning: Option<ReturningSpec>,
        /// The source rows, read by the Control Plane, each a standard
        /// msgpack map. The Data Plane builds the join map from them only.
        /// `None` is the unresolved shape every Control-Plane entry point
        /// intercepts; the Data Plane refuses it.
        #[serde(default)]
        source_rows: Option<Vec<Vec<u8>>>,
        /// See `PointDelete::rls_filters`; every returned row is a target row.
        #[serde(default)]
        rls_filters: Vec<u8>,
        /// Write policy of `target_collection`, evaluated against each
        /// matched target row's post-image — see `PointDelete::rls_write_check`.
        rls_write_check: RlsWriteCheck,
        /// See `PointPut::resolved_sum_targets`; resolved from a recon scan
        /// covering both sides of a join-key change.
        #[serde(default)]
        resolved_sum_targets: Vec<ResolvedSumTarget>,
        /// See `PointUpdate::declared_primary_key`.
        #[serde(default)]
        declared_primary_key: Option<String>,
        /// The target rows the join matches: `Current` for the newest
        /// committed version of each row, `TxnSnapshot` inside a transaction
        /// block for the rows visible at the block's snapshot with its staged
        /// writes merged on top. The source carries its own scope.
        #[serde(default)]
        target_system_time: SystemTimeScope,
    },

    /// Bulk update: scan + apply field updates to all matches.
    BulkUpdate {
        collection: QualifiedCollection,
        filters: Vec<u8>,
        updates: Vec<(String, UpdateValue)>,
        /// When `Some`, return updated documents projected per spec.
        #[serde(default)]
        returning: Option<ReturningSpec>,
        /// OLLP path: when `Some`, the executor verifies the actual matching
        /// surrogate set equals this sorted set before writing, else returns
        /// `ErrorCode::OllpRetryRequired`. `None` = no verification.
        #[serde(default)]
        ollp_predicted_surrogates: Option<Vec<u32>>,
        /// OLLP path, carried for symmetry with `BulkDelete`; the executor
        /// does not verify edge drift on this variant. `None` off OLLP.
        #[serde(default)]
        ollp_predicted_edges: Option<Vec<OllpPredictedEdge>>,
        /// See `PointDelete::rls_filters`.
        #[serde(default)]
        rls_filters: Vec<u8>,
        /// Write policy against each matched row's post-update image — see
        /// `PointDelete::rls_write_check`.
        rls_write_check: RlsWriteCheck,
        /// See `PointPut::resolved_sum_targets`; resolved from a recon scan
        /// covering both sides of a join-key change.
        #[serde(default)]
        resolved_sum_targets: Vec<ResolvedSumTarget>,
        /// See `PointUpdate::declared_primary_key`.
        #[serde(default)]
        declared_primary_key: Option<String>,
        /// The rows `filters` matches: `Current` for the newest committed
        /// version of each row, `TxnSnapshot` inside a transaction block for
        /// the rows visible at the block's snapshot with its staged writes
        /// merged on top. Only the match reads at this scope. The write
        /// stages or applies as for a current match.
        #[serde(default)]
        system_time: SystemTimeScope,
        /// See `PointUpdate::valid_time`. Each matched row keeps its own
        /// interval except for the bounds the change names.
        #[serde(default)]
        valid_time: ValidTimeChange,
    },

    /// Bulk delete: scan + delete all matches.
    BulkDelete {
        collection: QualifiedCollection,
        filters: Vec<u8>,
        /// When `Some`, return pre-deletion documents projected per spec.
        #[serde(default)]
        returning: Option<ReturningSpec>,
        /// See `BulkUpdate::ollp_predicted_surrogates`.
        #[serde(default)]
        ollp_predicted_surrogates: Option<Vec<u32>>,
        /// OLLP path: when `Some`, the executor recomputes the actual edge set
        /// (`surrogate, _from, _to, _type` per matched edge doc) and returns
        /// `OllpRetryRequired` before writing on any divergence, closing the
        /// recon→execute TOCTOU. `None` off OLLP.
        #[serde(default)]
        ollp_predicted_edges: Option<Vec<OllpPredictedEdge>>,
        /// See `PointDelete::rls_filters`.
        #[serde(default)]
        rls_filters: Vec<u8>,
        /// Write policy against each matched row's pre-deletion image (the
        /// only image a delete has) — see `PointDelete::rls_write_check`.
        rls_write_check: RlsWriteCheck,
        /// See `PointPut::resolved_sum_targets`.
        #[serde(default)]
        resolved_sum_targets: Vec<ResolvedSumTarget>,
        /// See `PointUpdate::declared_primary_key`. Names the column each
        /// removed row's identity is read from when staged.
        #[serde(default)]
        declared_primary_key: Option<String>,
        /// See `BulkUpdate::system_time`.
        #[serde(default)]
        system_time: SystemTimeScope,
        /// Optional cap on rows deleted (`DELETE ... LIMIT N`).
        #[serde(default)]
        limit: Option<usize>,
    },

    /// MERGE: join-based multi-action DML (INSERT/UPDATE/DELETE per WHEN
    /// arm). Builds a join map from the source, walks target rows applying
    /// the first matching `Matched` arm, then source rows with no target
    /// match applying `NotMatched` (INSERT), then optionally target rows
    /// with no source match applying `NotMatchedBySource`.
    Merge {
        target_collection: QualifiedCollection,
        /// See `UpdateFromJoin::source`.
        source: RowSource,
        /// Qualifier used for source columns in assignment expressions.
        source_alias: String,
        target_join_col: String,
        source_join_col: String,
        clauses: Vec<MergeClauseOp>,
        #[serde(default)]
        returning: Option<ReturningSpec>,
        /// Control-Plane-pre-assigned surrogates for NOT-MATCHED insert rows,
        /// keyed by source row id (the row's position in `source_rows`, as
        /// text). When `Some`, the handler re-verifies
        /// the insert set against these keys (`OllpRetryRequired` on drift,
        /// no write) and applies every arm in one redb transaction. `None`
        /// is the unresolved shape every Control-Plane entry point
        /// intercepts — never reaches the Data Plane.
        #[serde(default)]
        resolved_inserts: Option<Vec<(String, u32)>>,
        /// The same NOT-MATCHED surrogates keyed by the target document id
        /// each row stores under, index-aligned with `resolved_inserts`, so
        /// every applying node installs the `(collection, pk) → surrogate`
        /// binding a later point read by primary key resolves through. Empty
        /// when `resolved_inserts` is `None`. The handler never reads it.
        #[serde(default)]
        resolved_insert_identities: Vec<(String, u32)>,
        /// See `UpdateFromJoin::source_rows`.
        #[serde(default)]
        source_rows: Option<Vec<Vec<u8>>>,
        /// See `PointDelete::rls_filters`; every returned row is a target row.
        #[serde(default)]
        rls_filters: Vec<u8>,
        /// Write policy of `target_collection`: post-image for an
        /// UPDATE/INSERT arm, pre-image for a DELETE arm — see
        /// `PointDelete::rls_write_check`.
        rls_write_check: RlsWriteCheck,
        /// See `PointPut::resolved_sum_targets`, resolved from the RESOLVE
        /// pass's classification. INSERT credits, DELETE debits, UPDATE
        /// applies the difference (both sides on a join-key rewrite).
        #[serde(default)]
        resolved_sum_targets: Vec<ResolvedSumTarget>,
        /// See `PointUpdate::declared_primary_key`.
        #[serde(default)]
        declared_primary_key: Option<String>,
        /// See `UpdateFromJoin::target_system_time`.
        #[serde(default)]
        target_system_time: SystemTimeScope,
    },

    /// Cursor-paginated scan for the clone materializer. Returns
    /// `[next_cursor: bin, entries: [[id, surrogate, value_bytes, stamp], ...]]`.
    /// `value_bytes` is always MessagePack, transcoded from the source
    /// encoding. `stamp` is `[sys_from, valid_from_ms, valid_until_ms]` of
    /// the version read, or nil for a row a transaction overlay supplied.
    /// `next_cursor` empty = scan complete.
    ///
    /// Honors `system_time` on bitemporal collections; ignored otherwise.
    /// A clone copy reads `AsOf` its `as_of_lsn`, and a paged source read
    /// reads at its statement's cut.
    MaterializeScan {
        collection: QualifiedCollection,
        cursor: Vec<u8>,
        count: usize,
        /// `Current` or a point-in-time cut. The handler refuses
        /// `AllVersions`.
        system_time: nodedb_types::SystemTimeScope,
        /// Return each body as stored, transcoded to MessagePack with no
        /// `id` added. Every clone materializer copy reads these: a
        /// `HASH_CHAIN` link covers the stored contents, and a strict target
        /// refuses a field its schema lacks.
        #[serde(default)]
        raw_bodies: bool,
        /// The one row to read, by surrogate, in place of a page after
        /// `cursor`. A clone copy-up reads its source row this way.
        #[serde(default)]
        only_row: Option<Surrogate>,
    },

    /// Add a signed amount to a materialized-sum balance on a TARGET row.
    ///
    /// Source and target usually live on different cores, so this rides as
    /// its own Control-Plane-appended task homed on the target's vShard
    /// (like an implicit graph edge); the pair commits atomically through
    /// Calvin. Applied as a normal read-modify-write on the Data Plane.
    ApplyBalanceDelta {
        /// TARGET collection this op's task homes on.
        collection: QualifiedCollection,
        /// Target row's storage key (hex-encoded surrogate).
        document_id: String,
        /// Target row's cross-engine identity, resolved from the join value.
        surrogate: Surrogate,
        /// The balance column this delta moves.
        column: String,
        /// Signed amount to add, as an exact decimal STRING — never `f64`,
        /// which loses precision a balance cannot afford.
        delta: String,
        /// Binding's join column — a missing target fails with the same
        /// typed error the co-resident path raises.
        join_column: String,
        /// Join value that resolved to `surrogate`.
        join_value: String,
        /// The TARGET collection's declared `PRIMARY KEY` column, when it
        /// has one. Names the target row in its event and redo entry.
        #[serde(default)]
        declared_primary_key: Option<String>,
    },

    /// Read-only resolve pass over the wrapped write op: runs its full
    /// classification and reports what it would write, without writing,
    /// indexing, or emitting events. The Control-Plane expander turns the
    /// answer into concrete point ops.
    ///
    /// Valid inner ops: [`DocumentOp::Merge`], [`DocumentOp::UpdateFromJoin`],
    /// [`DocumentOp::PointUpdate`], [`DocumentOp::PointDelete`],
    /// [`DocumentOp::Upsert`], [`DocumentOp::BulkUpdate`],
    /// [`DocumentOp::BulkDelete`] — any other is rejected.
    ///
    /// Carries no check slot: it persists nothing. The wrapped op's write
    /// predicate still governs each resolved image. Classified as a read
    /// everywhere — permission, write class, lock keys, CDC, Calvin routing.
    ResolveWrite(Box<DocumentOp>),

    /// Apply exactly the mutations a [`DocumentOp::ResolveWrite`] reported,
    /// then return the reply it reported alongside them — the one shape
    /// every governed point/bulk document write resolves to.
    ///
    /// Every mutation's `precondition` is checked before the first runs; a
    /// mismatch fails the whole write with `ErrorCode::OllpRetryRequired`
    /// and mutates nothing.
    ResolvedWrite {
        mutations: Vec<super::resolved_mutation::DocumentResolvedMutation>,
        /// The statement's reply, decided at resolve time. Every replica
        /// returns it unchanged rather than recomputing it.
        response_payload: Vec<u8>,
        /// Always `RlsWriteCheck::DecidedEarlierInRequest` — this request
        /// already admitted these row images; the slot stays so apply runs
        /// the same write gate every path runs.
        rls_write_check: RlsWriteCheck,
    },
}
