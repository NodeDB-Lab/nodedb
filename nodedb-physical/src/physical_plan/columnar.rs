// SPDX-License-Identifier: Apache-2.0

//! Columnar engine base operations dispatched to the Data Plane.
//!
//! `ColumnarOp` is the base for all columnar-profile collections:
//! - **Plain columnar**: analytics collections without time semantics.
//! - **Timeseries**: extends with `time_range` + `bucket_interval_ms` (via `TimeseriesOp`).
//! - **Spatial**: extends with R-tree + OGC predicates (via `SpatialOp`).
//!
//! All profiles share the same `ColumnarMemtable` → `SegmentWriter` infrastructure.

use nodedb_types::{
    QualifiedCollection, RlsWriteCheck, Surrogate, SurrogateBitmap, SystemTimeScope,
};

use crate::physical_plan::document::ReturningSpec;

/// Intent carried on `ColumnarOp::Insert` — see enum docs.
#[derive(
    Clone,
    Copy,
    Debug,
    PartialEq,
    Eq,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub enum ColumnarInsertIntent {
    /// Plain `INSERT`. On columnar, duplicate PK is **not** an error —
    /// the prior row is tombstoned via the segment's delete bitmap and
    /// the new row is appended. Cross-engine SQL consistency is kept on
    /// the read side (`SELECT WHERE pk = X` returns one row) rather than
    /// the insert-error side, matching ClickHouse's append + dedup model.
    Insert,
    /// `INSERT ... ON CONFLICT DO NOTHING`: silent no-op on duplicate.
    InsertIfAbsent,
    /// `UPSERT` / `INSERT ... ON CONFLICT (pk) DO UPDATE`. Behaves like
    /// `Insert` when `on_conflict_updates` is empty (overwrite); when
    /// non-empty, the handler reads the existing row, applies the
    /// assignments (with `EXCLUDED.col` bound to the incoming row), and
    /// writes the merged result.
    Put,
    /// Plain `INSERT` on a collection whose `PRIMARY KEY` is declared on a
    /// natural key column (not `id` / `document_id`). Duplicate PK refuses
    /// the row with `RejectedConstraint` (SQLSTATE 23505) instead of the
    /// `Insert` tombstone-and-append behavior above.
    InsertUnique,
    /// A RESTORE re-issue of backed-up row versions. Each row installs at
    /// the `sys_from` and `sys_to` its `restored_versions` entry carries, the
    /// stamps its original writes took, and the insert folds them into the
    /// shared clock. A bitemporal row's `_ts_system` takes its `sys_from`.
    /// Only the restore path builds it: a client statement never chooses its
    /// own system time.
    Restore,
}

/// Base columnar physical operations.
#[derive(
    Debug,
    Clone,
    PartialEq,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub enum ColumnarOp {
    /// Read rows from columnar memtable + segments.
    ///
    /// Applies filters, projects columns, respects limit.
    /// No time-range semantics — that's `TimeseriesOp::Scan`.
    Scan {
        collection: QualifiedCollection,
        projection: Vec<String>,
        limit: usize,
        filters: Vec<u8>,
        rls_filters: Vec<u8>,
        /// ORDER BY terms, each an expression, applied against matching
        /// rows before the `limit` is enforced. Empty for scans with no
        /// ORDER BY.
        sort_keys: Vec<crate::physical_plan::SortKeySpec>,
        /// System-time selection. `Current` = current-state read; `AsOf(ms)` =
        /// rows whose `_ts_system` is ≤ ms; `AllVersions` = every `_ts_system`
        /// row ordered ascending (audit log), system-time column projected.
        /// Only meaningful for collections created `WITH BITEMPORAL`.
        #[serde(default)]
        system_time: SystemTimeScope,
        /// Bitemporal valid-time predicate: keep rows whose
        /// `[_ts_valid_from, _ts_valid_until)` interval contains this
        /// point. `None` = no valid-time filter.
        #[serde(default)]
        valid_at_ms: Option<i64>,
        /// Optional surrogate prefilter injected by a cross-engine sub-plan.
        /// When present, the scan skips rows whose surrogate is absent from
        /// this bitmap. `None` = no prefilter; full collection is scanned.
        #[serde(default)]
        prefilter: Option<SurrogateBitmap>,
        /// MessagePack-serialized `Vec<ComputedColumn>` for scalar projection
        /// expressions (e.g. JSON arrow operators). Empty when no computed
        /// columns are present in the query.
        #[serde(default)]
        computed_columns: Vec<u8>,
    },

    /// Insert rows into a columnar memtable.
    ///
    /// Accepts JSON or MessagePack payload. The memtable is created on
    /// first insert with schema inferred from the payload.
    ///
    /// `intent` distinguishes plain `INSERT` (upsert-semantics on columnar:
    /// duplicate PK tombstones the prior row and appends the new one) from
    /// `ON CONFLICT DO NOTHING` (`InsertIfAbsent` — silent skip on dup) and
    /// `UPSERT` / `ON CONFLICT (pk) DO UPDATE` (`Put` — optionally with
    /// per-row merges in `on_conflict_updates`).
    Insert {
        collection: QualifiedCollection,
        /// Row data. Format determined by `format` field.
        payload: Vec<u8>,
        /// "json" for JSON array of objects, "msgpack" for MessagePack,
        /// "ilp" for InfluxDB Line Protocol (delegated to timeseries path).
        format: String,
        /// INSERT / INSERT IF ABSENT / UPSERT distinction. See
        /// `ColumnarInsertIntent` for semantics per variant.
        intent: ColumnarInsertIntent,
        /// `ON CONFLICT (pk) DO UPDATE SET field = expr` assignments.
        /// Carried only when `intent == Put`; empty for `Insert`,
        /// `InsertIfAbsent`, and plain `UPSERT` (whole-row overwrite).
        /// Each `UpdateValue` is either a literal msgpack bytes payload
        /// or a `SqlExpr` the handler evaluates against the existing row
        /// plus the would-be-inserted row (with `EXCLUDED.col` resolution).
        on_conflict_updates: Vec<(String, super::document::UpdateValue)>,
        /// Per-row stable cross-engine identities, parallel to the rows
        /// in `payload`. CP-side assigner populates this in row order
        /// before dispatch. `vec![]` only in test fixtures (and length
        /// must equal the row count when populated).
        surrogates: Vec<Surrogate>,
        /// MessagePack-serialized `ColumnarSchema` from the DDL catalog.
        /// When non-empty, the Data Plane uses this schema to initialize the
        /// memtable engine instead of inferring the schema from the payload.
        /// This is required for columns whose SQL type is ambiguous at the
        /// Value level (e.g. JSON arrives as `Value::String` but must be
        /// stored in `ColumnData::Json`, not `ColumnData::String`).
        /// Empty when the caller carries no schema.
        #[serde(default)]
        schema_bytes: Vec<u8>,
        /// Sync provenance: identifies the originating peer and sequence for idempotency.
        #[serde(default)]
        provenance: Option<nodedb_types::sync::wire::SyncProvenance>,
        /// WAL record LSN for deduplication. Set by the WAL catch-up task so the
        /// Data Plane can skip records that have already been ingested or flushed
        /// to disk. `None` for live ingest (always accepted).
        #[serde(default)]
        wal_lsn: Option<u64>,
        /// System-time ordinal of the first row of a bitemporal insert. Row
        /// `i` of `payload` stamps `system_from + i` in `_ts_system`. The
        /// write funnel reserves the run on the node's ordinal clock right
        /// before the write's WAL record, so the live apply and every replay
        /// of the record stamp the same ordinals. `None` mints at apply: a
        /// Calvin stage stamps its transaction's ordinal, any other apply a
        /// fresh ordinal per row.
        #[serde(default)]
        system_from: Option<i64>,
        /// The stamps of each row of a RESTORE re-issue
        /// (`ColumnarInsertIntent::Restore`), index-aligned with the rows in
        /// `payload`. Each row installs at exactly its `sys_from` and ends at
        /// its `sys_to`, so the restored history equals the backed-up one.
        /// The WAL record and the replicated entry carry it, so a restart
        /// replay and every replica install the same versions. Empty for
        /// every other insert.
        #[serde(default)]
        restored_versions: Vec<nodedb_types::columnar::RestoredVersion>,
        /// Compiled row-level-security WRITE predicate (`Vec<ScanFilter>` as
        /// MessagePack), or the reason no predicate is attached. Carried only
        /// for the ON CONFLICT DO UPDATE shape, whose merged post-image
        /// exists only inside the handler; a plain insert's rows are decided
        /// at plan time instead.
        rls_write_check: RlsWriteCheck,
        /// When `Some`, return the STORED post-image of each written row
        /// projected per spec — the row assembled from the values that reached
        /// the engine, in schema order, so it matches what a `SELECT` on the
        /// same key produces. Never the caller's submitted body: an `ON
        /// CONFLICT DO UPDATE` merges against the stored row, so an echo of the
        /// request would report a row that does not exist.
        #[serde(default)]
        returning: Option<ReturningSpec>,
        /// Read filters gating the rows `returning` emits. Distinct from
        /// `rls_write_check` above, which decides whether the write happens at
        /// all: this one bounds what may be shown back, so a `RETURNING` row set
        /// never exceeds a `SELECT` by the same principal. A collection can
        /// carry a read policy and no write policy, in which case the write is
        /// unrestricted and only the visible row set shrinks.
        #[serde(default)]
        rls_filters: Vec<u8>,
    },

    /// Update rows matching filter predicates.
    ///
    /// Uses `MutationEngine` for plain/spatial profiles.
    Update {
        collection: QualifiedCollection,
        /// Serialized `Vec<ScanFilter>` (MessagePack).
        filters: Vec<u8>,
        /// Field assignments: `(column_name, value)`. An `Expr` value
        /// evaluates against each matched row's pre-image.
        updates: Vec<(String, super::document::UpdateValue)>,
        /// Whether an assignment names a primary-key column, so a matched row
        /// can take a new key. The Control Plane resolves such an update to a
        /// `ResolvedUpdate` before it is logged or staged: a moved row takes
        /// the surrogate bound to its new key, and only the Control Plane
        /// binds one. An apply that finds a moved row here refuses it.
        #[serde(default)]
        assigns_key: bool,
        /// System-time ordinal every new version this update writes to a
        /// bitemporal collection stamps in `_ts_system`, raised one above its
        /// key's bound row when that row sits at or above it. The write
        /// funnel fixes it right before the write's WAL record: the run the
        /// applied entry's leader reserved, else an ordinal of the node's
        /// clock. The live apply and every replay of the record stamp alike.
        /// `None` stamps at apply: a Calvin stage its transaction's ordinal,
        /// any other apply a fresh ordinal.
        #[serde(default)]
        system_from: Option<i64>,
        /// Compiled row-level-security WRITE predicate, evaluated against each
        /// row's post-image once the assignments have been applied, or the
        /// reason no predicate is attached.
        rls_write_check: RlsWriteCheck,
        /// The rows `filters` matches: `Current` for the newest committed
        /// version of each key, `TxnSnapshot` inside a transaction block for
        /// the rows visible at the block's snapshot with its staged writes
        /// merged on top. Only the match reads at this scope.
        #[serde(default)]
        system_time: SystemTimeScope,
        /// When `Some`, return the stored post-update image of each modified
        /// row projected per spec.
        #[serde(default)]
        returning: Option<ReturningSpec>,
        /// Read filters gating the rows `returning` emits.
        #[serde(default)]
        rls_filters: Vec<u8>,
    },

    /// Delete rows matching filter predicates.
    ///
    /// Uses `MutationEngine` for plain/spatial profiles.
    Delete {
        collection: QualifiedCollection,
        /// Serialized `Vec<ScanFilter>` (MessagePack).
        filters: Vec<u8>,
        /// System-time ordinal at which a delete on a bitemporal collection
        /// closes each removed key: the stamp of the tombstone version it
        /// appends, raised one above the key's bound row when that row sits
        /// at or above it. Fixed by the write funnel as for an update, so the
        /// live apply and every replay close at the same ordinal. `None`
        /// stamps at apply. A collection that is not bitemporal ignores it.
        #[serde(default)]
        system_from: Option<i64>,
        /// Compiled row-level-security WRITE predicate, evaluated against the
        /// pre-image of every row this removes, or the reason no predicate is
        /// attached.
        rls_write_check: RlsWriteCheck,
        /// See `ColumnarOp::Update::system_time`.
        #[serde(default)]
        system_time: SystemTimeScope,
        /// When `Some`, return the pre-delete image of each removed row
        /// projected per spec.
        #[serde(default)]
        returning: Option<ReturningSpec>,
        /// Read filters gating the rows `returning` emits.
        #[serde(default)]
        rls_filters: Vec<u8>,
        /// Optional cap on rows deleted (`DELETE ... LIMIT N`).
        #[serde(default)]
        limit: Option<usize>,
    },

    /// Update rows the Control Plane already resolved to concrete images.
    ///
    /// Built for a collection carrying a write policy, and for an update that
    /// assigns a primary-key column. The Control Plane resolved the predicate
    /// to a row set, decided the policy against each row's exact post-image
    /// while the writing identity was live, and bound the surrogate of each
    /// new key. So this carries the verdict, not a predicate to re-evaluate.
    /// The Data Plane applies exactly these rows and evaluates nothing.
    ResolvedUpdate {
        collection: QualifiedCollection,
        /// (primary key, full post-image) for each row the Control Plane
        /// resolved and the write policy admitted.
        rows: Vec<(nodedb_types::Value, Vec<nodedb_types::Value>)>,
        /// The surrogate bound to each row's new primary key, index-aligned
        /// with `rows`. `None` for a row that keeps its key. Empty when no row
        /// changes its key. The log carries it, so every replica and every
        /// replay stores a moved row under the same surrogate.
        #[serde(default)]
        new_surrogates: Vec<Option<Surrogate>>,
        /// Live `sys_from` ordinal captured for each row during resolve, used
        /// at apply time to reject concurrent drift with `OllpRetryRequired`.
        #[serde(default)]
        expected_versions: Vec<i64>,
        /// System-time ordinal every new version this update writes to a
        /// bitemporal collection stamps in `_ts_system`, raised one above its
        /// key's bound row when that row sits at or above it. The write
        /// funnel fixes it right before the write's WAL record: the run the
        /// applied entry's leader reserved, else an ordinal of the node's
        /// clock. The live apply and every replay of the record stamp alike.
        /// `None` stamps at apply: a Calvin stage its transaction's ordinal,
        /// any other apply a fresh ordinal.
        #[serde(default)]
        system_from: Option<i64>,
        rls_write_check: RlsWriteCheck,
        /// When `Some`, return the stored post-update image of each modified
        /// row projected per spec.
        #[serde(default)]
        returning: Option<ReturningSpec>,
        /// Read filters gating the rows `returning` emits.
        #[serde(default)]
        rls_filters: Vec<u8>,
    },

    /// Delete rows the Control Plane already resolved to concrete keys.
    ///
    /// Built only for a collection carrying a write policy. The Control
    /// Plane resolved the predicate to a row set and decided the policy
    /// against each row's pre-image while the writing identity was live,
    /// so this carries the verdict, not a predicate to re-evaluate. The
    /// Data Plane removes exactly these rows and evaluates nothing.
    ResolvedDelete {
        collection: QualifiedCollection,
        /// Primary key of each row the write policy admitted for removal.
        pks: Vec<nodedb_types::Value>,
        /// Live `sys_from` ordinal captured for each row during resolve, used
        /// at apply time to reject concurrent drift with `OllpRetryRequired`.
        #[serde(default)]
        expected_versions: Vec<i64>,
        /// System-time ordinal at which a delete on a bitemporal collection
        /// closes each removed key: the stamp of the tombstone version it
        /// appends, raised one above the key's bound row when that row sits
        /// at or above it. Fixed by the write funnel as for an update, so the
        /// live apply and every replay close at the same ordinal. `None`
        /// stamps at apply. A collection that is not bitemporal ignores it.
        #[serde(default)]
        system_from: Option<i64>,
        rls_write_check: RlsWriteCheck,
        /// Sync provenance of a Lite delete frame, for the idempotency gate.
        /// `None` for every other delete. A sync delete skips a key with
        /// no current row instead of refusing the statement.
        #[serde(default)]
        provenance: Option<nodedb_types::sync::wire::SyncProvenance>,
        /// When `Some`, return the pre-delete image of each removed row
        /// projected per spec.
        #[serde(default)]
        returning: Option<ReturningSpec>,
        /// Read filters gating the rows `returning` emits.
        #[serde(default)]
        rls_filters: Vec<u8>,
    },

    /// Resolve a predicate UPDATE/DELETE to the concrete rows it would write,
    /// deciding the write policy against those exact images.
    ///
    /// Read-only: it mutates nothing. The Control Plane runs this before
    /// proposing, then proposes the resolved rows instead of the predicate,
    /// because a follower has no writing identity to evaluate a predicate
    /// against.
    ResolveDml {
        collection: QualifiedCollection,
        /// Serialized `Vec<ScanFilter>` — the statement's WHERE clause.
        filters: Vec<u8>,
        /// Field assignments for an UPDATE. Empty for a DELETE.
        updates: Vec<(String, super::document::UpdateValue)>,
        /// True for UPDATE, false for DELETE.
        is_update: bool,
        rls_write_check: RlsWriteCheck,
        /// The rows `filters` matches, as for `ColumnarOp::Update::system_time`.
        #[serde(default)]
        system_time: SystemTimeScope,
    },

    /// Cursor-paginated raw scan for the clone materializer.
    ///
    /// Returns `(surrogate, row_value_bytes)` pairs plus next-cursor in one
    /// payload. Honors `system_as_of_ms` so the materializer reads source
    /// as-of the clone's `as_of_lsn` for bitemporal collections.
    MaterializeScan {
        collection: QualifiedCollection,
        cursor: Vec<u8>,
        count: usize,
        system_as_of_ms: Option<i64>,
    },

    /// `TRUNCATE` of a columnar or spatial collection: every row, every
    /// flushed segment, and every R-tree entry the collection's geometry
    /// columns produced. A bitemporal collection closes every current key
    /// with a tombstone version instead and keeps its history. Reports the
    /// number of live rows that existed.
    Truncate {
        collection: QualifiedCollection,
        /// `TRUNCATE ... RESTART IDENTITY`: the Control Plane resets the
        /// collection's sequences after the Data Plane clears the rows.
        #[serde(default)]
        restart_identity: bool,
        /// System-time ordinal at which a truncate of a bitemporal
        /// collection closes every current key, raised per key above its
        /// bound row, as for a delete. Fixed by the write funnel, so the live
        /// apply and every replay close at the same ordinal. `None` stamps at
        /// apply. A collection that is not bitemporal ignores it.
        #[serde(default)]
        system_from: Option<i64>,
        /// Erase every row and version even on a bitemporal collection. A
        /// backup restore clears this way before it reinstalls every
        /// version under the system time it carries.
        #[serde(default)]
        erase_history: bool,
        /// Sync provenance of a Lite truncate frame, for the idempotency
        /// gate. `None` for every other truncate.
        #[serde(default)]
        provenance: Option<nodedb_types::sync::wire::SyncProvenance>,
    },
}
