// SPDX-License-Identifier: Apache-2.0

//! The KV operation enum — the wire shape and nothing else.

use nodedb_types::{QualifiedCollection, RlsWriteCheck, Surrogate, SystemTimeScope};

use super::batch_intent::KvBatchIntent;
use super::counter_shape::KvCounterShape;
use super::declared_columns::KvDeclaredColumns;
use super::resolved_mutation::KvResolvedMutation;
use super::sorted_read::{SortedIndexRead, SortedIndexSpec};
use super::transfer_amount::TransferAmount;
use crate::physical_plan::document::{ReturningSpec, UpdateValue};

/// KV engine physical operations.
///
/// All operations target a hash-indexed collection with O(1) point lookups.
/// Keys and values are serialized as Binary Tuples.
#[derive(
    Debug,
    Clone,
    PartialEq,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub enum KvOp {
    /// Point lookup by primary key. Returns Binary Tuple value or nil.
    Get {
        collection: QualifiedCollection,
        key: Vec<u8>,
        /// RLS post-fetch filters. Evaluated after fetching the value.
        /// Returns nil on denial (no info leak).
        rls_filters: Vec<u8>,
        /// Clone snapshot-isolation ceiling: an entry with surrogate above
        /// this is treated as not-found, so post-AS-OF source bindings don't
        /// leak through a delegated clone `Get`. `None` for normal gets.
        #[serde(default)]
        surrogate_ceiling: Option<u32>,
        /// The system-time cut the read answers at. `Current` reads the
        /// newest version. `AsOf` / `Pinned` read the version visible at the
        /// cut. `AllVersions` reads the newest version.
        #[serde(default)]
        system_time: SystemTimeScope,
    },

    /// Insert or update (RESP SET / SQL UPSERT semantics). Writes a Binary
    /// Tuple value keyed by primary key, overwriting any existing row.
    ///
    /// If the collection has secondary indexes, they are maintained synchronously.
    /// If no secondary indexes, takes the zero-index fast path.
    Put {
        collection: QualifiedCollection,
        /// The declared columns `value` re-types under, live and in replay.
        declared_columns: KvDeclaredColumns,
        key: Vec<u8>,
        /// Binary Tuple encoded value (all value columns).
        value: Vec<u8>,
        /// Per-key TTL override in milliseconds. 0 = use collection default.
        ttl_ms: u64,
        /// Stable cross-engine identity assigned by the CP-side
        /// `SurrogateAssigner` from `(collection, key)`. Never
        /// `Surrogate::ZERO`: a write that carries it is refused.
        surrogate: Surrogate,
        /// When `Some`, return the STORED post-image (row as `SELECT` would
        /// show it, `key` included). Never the caller's submitted body.
        #[serde(default)]
        returning: Option<ReturningSpec>,
        /// Read filters bounding `returning` to what a `SELECT` by the same
        /// principal would show.
        #[serde(default)]
        rls_filters: Vec<u8>,
        /// Sync provenance of a Lite KV push. `Some` puts the write behind
        /// the sync idempotency gate. `None` for every other write.
        #[serde(default)]
        provenance: Option<nodedb_types::sync::wire::SyncProvenance>,
        /// Write policy evaluated against both the incoming value and any
        /// existing stored row replaced at `key`.
        rls_write_check: RlsWriteCheck,
    },

    /// SQL `INSERT` semantics: write only if the key does not already exist.
    /// Returns `unique_violation` (SQLSTATE 23505) on duplicate key. RESP
    /// `SET` and `UPSERT` continue to use `Put`.
    Insert {
        collection: QualifiedCollection,
        /// See `Put::declared_columns`.
        declared_columns: KvDeclaredColumns,
        key: Vec<u8>,
        value: Vec<u8>,
        ttl_ms: u64,
        /// Stable cross-engine identity. Never `Surrogate::ZERO`.
        surrogate: Surrogate,
        /// See `Put::returning`.
        #[serde(default)]
        returning: Option<ReturningSpec>,
        /// See `Put::rls_filters`.
        #[serde(default)]
        rls_filters: Vec<u8>,
        /// Write policy evaluated against the incoming value (and any replaced
        /// row if ever applied over a key).
        rls_write_check: RlsWriteCheck,
    },

    /// SQL `INSERT ... ON CONFLICT DO NOTHING` semantics: write if the key
    /// does not exist, silently no-op on duplicate. No error on conflict.
    InsertIfAbsent {
        collection: QualifiedCollection,
        /// See `Put::declared_columns`.
        declared_columns: KvDeclaredColumns,
        key: Vec<u8>,
        value: Vec<u8>,
        ttl_ms: u64,
        /// Stable cross-engine identity. Never `Surrogate::ZERO`.
        surrogate: Surrogate,
        /// See `Put::returning`.
        #[serde(default)]
        returning: Option<ReturningSpec>,
        /// See `Put::rls_filters`.
        #[serde(default)]
        rls_filters: Vec<u8>,
    },

    /// SQL `INSERT ... ON CONFLICT (key) DO UPDATE SET ...` semantics:
    /// write if absent; on duplicate, read-modify-write — apply the
    /// `updates` (which may reference `EXCLUDED.col` on the incoming row)
    /// to the existing value and write the merged result. `value` is the
    /// would-be-inserted row, used both as the write target when absent
    /// and as `EXCLUDED` when the handler evaluates expressions.
    InsertOnConflictUpdate {
        collection: QualifiedCollection,
        /// The declared columns both branches re-type the row under.
        declared_columns: KvDeclaredColumns,
        key: Vec<u8>,
        value: Vec<u8>,
        ttl_ms: u64,
        updates: Vec<(String, crate::physical_plan::document::UpdateValue)>,
        /// Stable cross-engine identity. Never `Surrogate::ZERO`.
        surrogate: Surrogate,
        /// Write policy against the body actually persisted — insert branch
        /// or the conflict-merge, neither of which exists at plan time.
        /// Distinct from `rls_filters`: never conflate write gate and redaction.
        rls_write_check: RlsWriteCheck,
        /// When `Some`, return the STORED post-image: merged row on conflict,
        /// inserted row otherwise. Never the submitted body.
        #[serde(default)]
        returning: Option<ReturningSpec>,
        /// See `Put::rls_filters`.
        #[serde(default)]
        rls_filters: Vec<u8>,
    },

    /// Delete by primary key(s). Returns count of keys actually deleted.
    Delete {
        collection: QualifiedCollection,
        keys: Vec<Vec<u8>>,
        /// Compiled row-level-security WRITE predicate, evaluated in the Data
        /// Plane against the stored row being removed, or the reason no
        /// predicate is attached. Only `RlsWriteCheck::Predicate` makes the
        /// handler read the pre-image at all.
        rls_write_check: RlsWriteCheck,
        /// When `Some`, return the STORED pre-image of every removed row
        /// (row as `SELECT` showed it, `key` included).
        #[serde(default)]
        returning: Option<ReturningSpec>,
        /// See `Put::rls_filters`.
        #[serde(default)]
        rls_filters: Vec<u8>,
        /// See `Put::provenance`.
        #[serde(default)]
        provenance: Option<nodedb_types::sync::wire::SyncProvenance>,
    },

    /// Cursor-based scan with optional filter predicate.
    Scan {
        collection: QualifiedCollection,
        /// Opaque cursor from a previous scan. Empty = start from beginning.
        cursor: Vec<u8>,
        /// Maximum entries to return in this batch.
        count: usize,
        /// Optional filter predicates (same format as DocumentScan filters).
        filters: Vec<u8>,
        /// Row-level security and permission-tree read filters (serialized
        /// `Vec<ScanFilter>`), evaluated fail-closed before `filters`.
        #[serde(default)]
        rls_filters: Vec<u8>,
        /// Output column names to keep. Empty = emit the full row.
        #[serde(default)]
        projection: Vec<String>,
        /// Serialized `Vec<ComputedColumn>` (MessagePack), same encoding as
        /// `DocumentOp::Scan::computed_columns`. Empty = none.
        #[serde(default)]
        computed_columns: Vec<u8>,
        /// Optional glob pattern for key matching (e.g., "user:*").
        match_pattern: Option<String>,
        /// ORDER BY terms, each an expression, applied to the scan result
        /// before encoding. Empty = unsorted (engine native order).
        #[serde(default)]
        sort_keys: Vec<crate::physical_plan::SortKeySpec>,
        /// See `Get::surrogate_ceiling`; drops entries above the ceiling.
        #[serde(default)]
        surrogate_ceiling: Option<u32>,
        /// The system-time cut the scan reads at. `AsOf` / `Pinned` read
        /// every row visible at the cut. `AllVersions` reads every version of
        /// every row, oldest first per key.
        #[serde(default)]
        system_time: SystemTimeScope,
        /// Answer stamped sync envelopes `{id, data, valid_from_ms,
        /// valid_until_ms}` in place of bare rows. `id` is the entry's own
        /// key, never a body field. A KV row keeps no valid interval, so each
        /// envelope names all time. Such a scan carries no projection,
        /// computed column or sort key.
        #[serde(default)]
        sync_envelopes: bool,
    },

    /// Set or update TTL on an existing key.
    Expire {
        collection: QualifiedCollection,
        key: Vec<u8>,
        /// TTL in milliseconds from now.
        ttl_ms: u64,
        /// Compiled row-level-security WRITE predicate, or the reason no
        /// predicate is attached. The body is unchanged by a TTL mutation, so
        /// the stored row is both the pre- and the post-image and the Data
        /// Plane decides it before touching the expiry metadata.
        rls_write_check: RlsWriteCheck,
    },

    /// Remove TTL from an existing key (make it persistent).
    Persist {
        collection: QualifiedCollection,
        key: Vec<u8>,
        /// Compiled row-level-security WRITE predicate — see `Expire`, which
        /// this mirrors: the row body does not change, so the stored row is
        /// the image the policy decides.
        rls_write_check: RlsWriteCheck,
    },

    /// Get remaining TTL for a key without fetching the value.
    ///
    /// Returns JSON `{"ttl_ms": N}` where N is:
    /// - `-2` — key does not exist
    /// - `-1` — key exists but has no TTL (persistent)
    /// - `>= 0` — remaining milliseconds until expiry
    GetTtl {
        collection: QualifiedCollection,
        key: Vec<u8>,
    },

    /// Batch get: fetch multiple keys in a single bridge round-trip.
    BatchGet {
        collection: QualifiedCollection,
        keys: Vec<Vec<u8>>,
        /// RLS filters applied post-fetch (no pushdown slot in storage) —
        /// same shape `KvOp::Get` and `DocumentOp::PointGet` use.
        #[serde(default)]
        rls_filters: Vec<u8>,
        /// See `Get::system_time`.
        #[serde(default)]
        system_time: SystemTimeScope,
    },

    /// Batch put: write multiple key-value pairs atomically, as one request
    /// and one durable write. A multi-row SQL `INSERT` / `UPSERT` lowers to
    /// it, with `intent` set to the statement's rule for a stored key.
    BatchPut {
        collection: QualifiedCollection,
        /// The declared columns every entry's value re-types under.
        declared_columns: KvDeclaredColumns,
        /// `(key, value)` pairs.
        entries: Vec<(Vec<u8>, Vec<u8>)>,
        /// Per-entry TTL override in milliseconds, parallel to `entries`.
        /// `0` (or empty / omitted slot) = use collection default / no TTL.
        #[serde(default)]
        entry_ttls_ms: Vec<u64>,
        /// What a key already stored, or repeated in `entries`, does.
        #[serde(default)]
        intent: KvBatchIntent,
        /// Stable cross-engine identity for each entry, same order and
        /// length as `entries`, assigned by the CP-side `SurrogateAssigner`
        /// from `(collection, key)` -- the same mechanism `Put`/`Insert`
        /// use. Never `Surrogate::ZERO`.
        #[serde(default)]
        surrogates: Vec<Surrogate>,
        /// When `Some`, return one row per written entry — the STORED
        /// post-image of each, in `entries` order — projected per spec.
        #[serde(default)]
        returning: Option<ReturningSpec>,
        /// Read filters gating the rows `returning` emits — see
        /// `Put::rls_filters`.
        #[serde(default)]
        rls_filters: Vec<u8>,
        /// Write policy evaluated against both the incoming values and any
        /// existing stored rows replaced by overwriting intents.
        rls_write_check: RlsWriteCheck,
    },

    /// Register a secondary index on a value field (DDL).
    ///
    /// Dispatched when `CREATE INDEX idx ON kv_collection (field)` is executed.
    /// If `backfill` is true, scans all existing entries to populate the index.
    RegisterIndex {
        collection: QualifiedCollection,
        /// Field name to index (must match a column in the KV schema).
        field: String,
        /// Position of the field in the schema column list.
        field_position: usize,
        /// Whether to backfill the index with existing entries.
        ///
        /// `false` over a collection that already holds rows gives an index
        /// that lacks those rows. No equality probes such an index: a
        /// `WHERE field = x` reads the whole collection, so results stay
        /// correct and only the speed differs. An index registered before
        /// the first row, or with backfill, answers every equality.
        backfill: bool,
    },

    /// Remove a secondary index from a value field (DDL).
    DropIndex {
        collection: QualifiedCollection,
        field: String,
    },

    /// Extract one or more fields from a key's value (HGET/HMGET).
    ///
    /// Deserializes the stored value, extracts the named fields, and returns
    /// them as a JSON object. O(1) key lookup + field extraction.
    FieldGet {
        collection: QualifiedCollection,
        key: Vec<u8>,
        /// Field names to extract.
        fields: Vec<String>,
        /// See `BatchGet::rls_filters`.
        #[serde(default)]
        rls_filters: Vec<u8>,
        /// See `Get::system_time`.
        #[serde(default)]
        system_time: SystemTimeScope,
    },

    /// Update specific fields in a key's value (HSET): read-modify-write,
    /// merges field updates, maintains secondary indexes.
    FieldSet {
        collection: QualifiedCollection,
        /// The declared columns the merged row re-types under.
        declared_columns: KvDeclaredColumns,
        key: Vec<u8>,
        /// Field name → new value (literal msgpack or SQL expression).
        updates: Vec<(String, UpdateValue)>,
        /// Content-addressed identity on `(collection, key)`, threaded to the
        /// write-back so a field merge keeps the row's original surrogate.
        surrogate: Surrogate,
        /// Update only an existing row. `true` for SQL UPDATE (an absent key
        /// is a no-op); `false` for the RESP hash-set family, which creates
        /// the row.
        #[serde(default)]
        if_present: bool,
        /// Write policy evaluated against the merged body, which exists only
        /// after the stored row is read and updates applied.
        rls_write_check: RlsWriteCheck,
        /// When `Some`, return the STORED post-image (merged row as `SELECT`
        /// shows it, `key` included). Never the caller's submitted updates.
        #[serde(default)]
        returning: Option<ReturningSpec>,
        /// See `Put::rls_filters`.
        #[serde(default)]
        rls_filters: Vec<u8>,
    },

    /// Truncate: delete ALL entries in a KV collection.
    Truncate {
        collection: QualifiedCollection,
        /// `TRUNCATE ... RESTART IDENTITY`: the Control Plane resets the
        /// collection's sequences after the Data Plane clears the entries.
        #[serde(default)]
        restart_identity: bool,
    },

    /// Atomic increment: init 0 if absent. A raw body is decimal text in and
    /// out, and a body that is not a decimal i64 is a counter fault. A typed
    /// row moves its first integer column. Overflow is a counter fault, never
    /// a wrap. `ttl_ms > 0` sets/resets TTL; `0` preserves it.
    Incr {
        collection: QualifiedCollection,
        /// The declared columns the computed image re-types under.
        declared_columns: KvDeclaredColumns,
        key: Vec<u8>,
        delta: i64,
        /// TTL in milliseconds. 0 = preserve existing TTL.
        ttl_ms: u64,
        /// See `FieldSet::surrogate`.
        surrogate: Surrogate,
        /// Write policy evaluated against the computed post-increment image
        /// inside the engine, not guessed by the handler.
        rls_write_check: RlsWriteCheck,
        /// The row an absent key becomes.
        shape: KvCounterShape,
    },

    /// Atomic float increment on a numeric value. Returns new value.
    ///
    /// A raw body is decimal text in and out, added exactly. A typed row's
    /// column adds in `f64`. A NaN or infinite result is a counter fault.
    IncrFloat {
        collection: QualifiedCollection,
        /// See `Incr::declared_columns`.
        declared_columns: KvDeclaredColumns,
        key: Vec<u8>,
        /// The increment as the client's decimal text, checked at the
        /// protocol boundary. It is parsed once, where it is added, so no
        /// digit is lost to an `f64` on the way.
        delta: String,
        /// Stable cross-engine identity. Never `Surrogate::ZERO`.
        surrogate: Surrogate,
        /// Compiled row-level-security WRITE predicate — see `Incr`, whose
        /// engine-internal compute-and-persist this mirrors.
        rls_write_check: RlsWriteCheck,
        /// The row an absent key becomes.
        shape: KvCounterShape,
    },

    /// Compare-and-swap: set value to `new_value` only if current equals `expected`.
    ///
    /// Returns JSON `{"success": bool, "current_value": "<base64>"}`.
    /// If key doesn't exist and `expected` is empty, creates the key (create-if-not-exists).
    Cas {
        collection: QualifiedCollection,
        /// See `Incr::declared_columns`.
        declared_columns: KvDeclaredColumns,
        key: Vec<u8>,
        expected: Vec<u8>,
        new_value: Vec<u8>,
        /// Stable cross-engine identity. Never `Surrogate::ZERO`.
        surrogate: Surrogate,
        /// Compiled row-level-security WRITE predicate, evaluated against
        /// `new_value` before the swap is attempted, or the reason no
        /// predicate is attached.
        rls_write_check: RlsWriteCheck,
    },

    /// Atomic get-and-set: set new value, return old value.
    ///
    /// Returns the previous value (or null if key didn't exist).
    GetSet {
        collection: QualifiedCollection,
        /// See `Incr::declared_columns`.
        declared_columns: KvDeclaredColumns,
        key: Vec<u8>,
        new_value: Vec<u8>,
        /// Stable cross-engine identity. Never `Surrogate::ZERO`.
        surrogate: Surrogate,
        /// Row-level-security READ filters applied to the OLD value this op
        /// hands back. The reply is a row body, so a row the read policy hides
        /// must come back absent rather than being disclosed by the write that
        /// replaced it.
        #[serde(default)]
        rls_filters: Vec<u8>,
        /// Compiled row-level-security WRITE predicate, evaluated against
        /// `new_value` before the swap, or the reason no predicate is
        /// attached. Never an alias of `rls_filters`: one decides what may be
        /// shown, the other what may be written.
        rls_write_check: RlsWriteCheck,
    },

    // ── Atomic Transfer Operations ───────────────────────────────────
    /// Atomic fungible transfer: read-validate-write in one Data Plane pass.
    ///
    /// Reads source and dest values, validates source.field >= amount,
    /// then atomically writes both updated values. No TOCTOU race.
    Transfer {
        collection: QualifiedCollection,
        /// The declared columns both written rows re-type under.
        declared_columns: KvDeclaredColumns,
        source_key: Vec<u8>,
        dest_key: Vec<u8>,
        field: String,
        /// Amount to transfer, typed by the field it moves: exact for a
        /// `DECIMAL` field, a float otherwise.
        amount: TransferAmount,
        /// Debit (source) row's identity, content-addressed on `(collection,
        /// source_key)`, threaded to the write-back.
        debit_surrogate: Surrogate,
        /// Credit (dest) row's identity, content-addressed on `(collection,
        /// dest_key)` — distinct from `debit_surrogate` so the rows never
        /// collapse onto one identity.
        credit_surrogate: Surrogate,
        /// Write policy for the (single) collection both rows live in. Both
        /// post-images are decided against it before either persists, so a
        /// transfer cannot half-apply.
        rls_write_check: RlsWriteCheck,
    },

    /// Atomic non-fungible item transfer: verifies source owns the item,
    /// then atomically deletes from source and inserts at dest. `NotFound`
    /// if source doesn't own it.
    TransferItem {
        source_collection: QualifiedCollection,
        dest_collection: QualifiedCollection,
        /// The declared columns of `dest_collection` the moved row re-types
        /// under.
        declared_columns: KvDeclaredColumns,
        item_key: Vec<u8>,
        dest_key: Vec<u8>,
        /// Moved row's identity at its destination, content-addressed on
        /// `(dest_collection, dest_key)`.
        surrogate: Surrogate,
        /// Write policy of the SOURCE collection, decided against the row
        /// being removed.
        source_rls_write_check: RlsWriteCheck,
        /// Write policy of the DESTINATION collection. Kept separate from
        /// the source check: an identity may give a row up but not receive it.
        dest_rls_write_check: RlsWriteCheck,
    },

    // ── Sorted Index (Leaderboard) Operations ──────────────────────────
    /// Register a sorted index on a KV collection (DDL).
    RegisterSortedIndex {
        collection: QualifiedCollection,
        index_name: String,
        /// Sort columns: (column_name, direction "ASC"/"DESC").
        sort_columns: Vec<(String, String)>,
        /// Primary key column name.
        key_column: String,
        /// Window type: "none", "daily", "weekly", "monthly", or "custom".
        window_type: String,
        /// Window timestamp column (empty if window_type == "none").
        window_timestamp_column: String,
        /// Custom window start (ms since epoch, 0 if N/A).
        window_start_ms: u64,
        /// Custom window end (ms since epoch, 0 if N/A).
        window_end_ms: u64,
    },

    /// Drop a sorted index.
    DropSortedIndex { index_name: String },

    /// Get the 1-based rank of a key in a sorted index.
    SortedIndexRank {
        index_name: String,
        primary_key: Vec<u8>,
        /// The system-time cut the read answers at. `Current` reads the
        /// registered tree. `AsOf` / `Pinned` read the index as it stood at
        /// the cut: built from the rows visible there. `AllVersions` reads
        /// the newest version, as `Get` does.
        #[serde(default)]
        system_time: SystemTimeScope,
    },

    /// Get the top K entries from a sorted index.
    SortedIndexTopK {
        index_name: String,
        k: u32,
        /// The system-time cut the read answers at. `Current` reads the
        /// registered tree. `AsOf` / `Pinned` read the index as it stood at
        /// the cut: built from the rows visible there. `AllVersions` reads
        /// the newest version, as `Get` does.
        #[serde(default)]
        system_time: SystemTimeScope,
    },

    /// Get entries in a score range from a sorted index.
    SortedIndexRange {
        index_name: String,
        score_min: Option<Vec<u8>>,
        score_max: Option<Vec<u8>>,
        /// The system-time cut the read answers at. `Current` reads the
        /// registered tree. `AsOf` / `Pinned` read the index as it stood at
        /// the cut: built from the rows visible there. `AllVersions` reads
        /// the newest version, as `Get` does.
        #[serde(default)]
        system_time: SystemTimeScope,
    },

    /// Get total count of entries in a sorted index.
    SortedIndexCount {
        index_name: String,
        /// The system-time cut the read answers at. `Current` reads the
        /// registered tree. `AsOf` / `Pinned` read the index as it stood at
        /// the cut: built from the rows visible there. `AllVersions` reads
        /// the newest version, as `Get` does.
        #[serde(default)]
        system_time: SystemTimeScope,
    },

    /// Get the sort key (score) for a key in a sorted index (ZSCORE equivalent).
    SortedIndexScore {
        index_name: String,
        primary_key: Vec<u8>,
        /// The system-time cut the read answers at. `Current` reads the
        /// registered tree. `AsOf` / `Pinned` read the index as it stood at
        /// the cut: built from the rows visible there. `AllVersions` reads
        /// the newest version, as `Get` does.
        #[serde(default)]
        system_time: SystemTimeScope,
    },

    /// A sorted-index read inside an explicit transaction block.
    ///
    /// The Data Plane answers it from a transaction-local tree. It builds the
    /// tree from the collection's base rows with the transaction's staged
    /// writes folded in, so the read sees the transaction's own writes and an
    /// index the transaction created. Routed by `collection`, the core that
    /// holds the rows.
    SortedIndexTxnRead {
        collection: QualifiedCollection,
        index_name: String,
        /// The definition of an index this transaction created and has not
        /// committed. `None` reads the definition registered on the core.
        pending: Option<SortedIndexSpec>,
        read: SortedIndexRead,
        /// The base rows the transaction-local tree is built from: `Current`
        /// for the newest committed version of each key, `TxnSnapshot` for
        /// the keys visible at the block's snapshot. The transaction's
        /// staged writes fold in on top at either scope.
        #[serde(default)]
        system_time: SystemTimeScope,
    },

    /// Cursor-paginated raw scan for the clone materializer.
    ///
    /// Unlike `Scan`, this returns raw `(key, value)` byte pairs **plus** the
    /// next-cursor in a single payload, so the materializer can drive the
    /// scan to completion in O(N / count) round-trips. The response payload
    /// is msgpack-encoded as a 2-element array:
    ///   `[ next_cursor: bytes, entries: [[key, value, sys_from, expire_at_ms], ...] ]`
    /// Each entry carries the system-time ordinal of the version read and
    /// its absolute expiry (`0` for none). `next_cursor` is empty when the
    /// scan is complete.
    MaterializeScan {
        collection: QualifiedCollection,
        cursor: Vec<u8>,
        count: usize,
        /// The system-time cut the scan reads at. `Current` scans the live
        /// rows. `AsOf` / `Pinned` scan every row visible at the cut.
        /// `AllVersions` scans the newest version of every row. A cursor is
        /// valid only for the scope it came from.
        #[serde(default)]
        system_time: SystemTimeScope,
        /// The one key to read in place of a page after `cursor`. A clone
        /// copy-up reads its source key this way.
        #[serde(default)]
        only_key: Option<Vec<u8>>,
    },

    // ── Resolve-before-propose (governed state-dependent writes) ────────
    /// Read-only: report every mutation the wrapped write would apply, and
    /// the response payload it would return, without applying anything.
    ///
    /// The wrapped op is the intercepted write verbatim, live write predicate
    /// included — the handler decides the policy against the exact images it
    /// computes here, where the writing identity is still available. A
    /// follower has none, so the predicate can never cross the Raft wire.
    ResolveWrite(Box<KvOp>),

    /// Apply exactly the mutations a [`KvOp::ResolveWrite`] reported, then
    /// return `response_payload` verbatim.
    ///
    /// No predicate is evaluated and no image is recomputed: the Control
    /// Plane already decided both, and `rls_write_check` carries the verdict
    /// (`RlsWriteCheck::DecidedEarlierInRequest`). Every mutation's
    /// `precondition` is checked against current state before the first one
    /// applies, so a resolution that drifted under a concurrent write applies
    /// nothing and asks for a retry.
    ResolvedWrite {
        mutations: Vec<KvResolvedMutation>,
        /// The statement's reply, decided while resolving. Applying nodes
        /// return it unchanged, so leader and follower report the same thing.
        response_payload: Vec<u8>,
        rls_write_check: RlsWriteCheck,
    },

    // ── Predicate DML (SQL UPDATE / DELETE with no resolvable primary key) ──
    /// Merge `updates` into every row matching `filters`.
    ///
    /// The predicate form of [`KvOp::FieldSet`]: the plan carries the
    /// predicate, not a key list, since `WHERE` selects rows only once the
    /// Data Plane scans current state. Uses the same merge as `FieldSet`.
    PredicateUpdate {
        collection: QualifiedCollection,
        /// The declared columns each merged row re-types under.
        declared_columns: KvDeclaredColumns,
        /// Serialized `Vec<ScanFilter>` (MessagePack). Empty matches every row.
        filters: Vec<u8>,
        /// Field assignments: `(field_name, UpdateValue)`.
        updates: Vec<(String, UpdateValue)>,
        /// Compiled row-level-security WRITE predicate, evaluated against each
        /// matched row's post-image once the assignments have been applied, or
        /// the reason no predicate is attached.
        rls_write_check: RlsWriteCheck,
        /// When `Some`, return one row per matched key — the STORED
        /// post-image of each, in scan order — projected per spec.
        #[serde(default)]
        returning: Option<ReturningSpec>,
        /// See `Put::rls_filters`.
        #[serde(default)]
        rls_filters: Vec<u8>,
        /// The rows `filters` matches: `Current` for the newest committed
        /// version of each key, `TxnSnapshot` inside a transaction block for
        /// the keys visible at the block's snapshot with its staged writes
        /// merged on top. Only the match reads at this scope.
        #[serde(default)]
        system_time: SystemTimeScope,
    },

    /// Delete every row matching `filters`.
    ///
    /// The predicate form of [`KvOp::Delete`], which it delegates to once the
    /// scan has resolved the matching keys.
    PredicateDelete {
        collection: QualifiedCollection,
        /// Serialized `Vec<ScanFilter>` (MessagePack). Empty matches every row.
        filters: Vec<u8>,
        /// Compiled row-level-security WRITE predicate, evaluated against the
        /// pre-image of every row this removes.
        rls_write_check: RlsWriteCheck,
        /// When `Some`, return one row per removed key — the STORED
        /// pre-image of each, in scan order — projected per spec.
        #[serde(default)]
        returning: Option<ReturningSpec>,
        /// See `Put::rls_filters`.
        #[serde(default)]
        rls_filters: Vec<u8>,
        /// See `PredicateUpdate::system_time`.
        #[serde(default)]
        system_time: SystemTimeScope,
        /// Optional cap on rows deleted (`DELETE ... LIMIT N`).
        #[serde(default)]
        limit: Option<usize>,
    },
}

impl KvOp {
    /// Return the TTL (in milliseconds) for `entry_index` of a `BatchPut`,
    /// defaulting to `0` when `entry_ttls_ms` is empty or shorter than `entries`.
    pub fn batch_entry_ttl_ms(entry_ttls_ms: &[u64], entry_index: usize) -> u64 {
        entry_ttls_ms.get(entry_index).copied().unwrap_or(0)
    }

    /// Return a `count`-length slice of per-entry TTLs, padding with `0` when
    /// `entry_ttls_ms` is empty or shorter than `count`.
    pub fn normalize_batch_ttls(
        entry_ttls_ms: &[u64],
        count: usize,
    ) -> std::borrow::Cow<'_, [u64]> {
        if entry_ttls_ms.len() == count {
            std::borrow::Cow::Borrowed(entry_ttls_ms)
        } else {
            let mut out = Vec::with_capacity(count);
            for i in 0..count {
                out.push(Self::batch_entry_ttl_ms(entry_ttls_ms, i));
            }
            std::borrow::Cow::Owned(out)
        }
    }
}
