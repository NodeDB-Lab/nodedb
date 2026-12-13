// SPDX-License-Identifier: BUSL-1.1

//! The `Error` enum: internal actionable errors, grouped by subsystem —
//! write path, read path, routing, client input, infrastructure — plus the
//! crate's `Result<T>` alias. One `thiserror` sum type, not nested
//! per-subsystem enums, so `match crate::Error::Variant` keeps resolving.
//! `From` impls live in [`super::conversions`]; the reverse in `crate::error_from`.

use crate::event::cdc::CdcOffset;
use crate::types::{RequestId, TenantId, VShardId};

/// The committed and attempted offsets of an [`Error::OffsetRegression`].
/// The variant boxes them, so this rare error does not set the size of
/// every `Error`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RegressedOffsets {
    /// The partition's committed offset.
    pub current: CdcOffset,
    /// The lower offset the commit attempted.
    pub attempted: CdcOffset,
}

/// Internal actionable errors; public conversion hides infrastructure details.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    // --- Write path errors ---
    #[error("constraint violation on {collection}: {detail}")]
    RejectedConstraint {
        collection: String,
        constraint: String,
        detail: String,
    },

    #[error("authorization denied for tenant {tenant_id} on {resource}")]
    RejectedAuthz {
        tenant_id: TenantId,
        resource: String,
    },

    #[error(
        "offset regression on stream '{stream}' group '{group}' partition {partition_id}: \
         attempted position {} < current committed position {}",
        .offsets.attempted,
        .offsets.current
    )]
    OffsetRegression {
        stream: String,
        group: String,
        partition_id: u32,
        offsets: Box<RegressedOffsets>,
    },

    #[error("request {request_id} exceeded deadline")]
    DeadlineExceeded { request_id: RequestId },

    #[error("write conflict on {collection}/{document_id}, retry with idempotency key")]
    ConflictRetry {
        collection: String,
        document_id: String,
    },

    /// Cross-shard OCC abort; clients retry as SQLSTATE `40001`.
    #[error(
        "cross-shard transaction aborted: serialization conflict (read-set validation failed); retry"
    )]
    CalvinSerializationConflict,

    /// Cross-shard abort caused by a participant error, NOT by OCC: no read-set
    /// was validated, so it is never reported as a serialization conflict.
    #[error(
        "cross-shard transaction aborted: a participant vShard returned an error before any \
         read-set was validated; retry"
    )]
    CalvinParticipantError,

    /// A statement of a transaction block whose snapshot is older than
    /// `[tuning.network] txn_snapshot_max_age_secs`. Clients retry the block
    /// as SQLSTATE `40001`.
    #[error(
        "transaction snapshot is {age_ms}ms old, past the {limit_ms}ms limit \
         (txn_snapshot_max_age_secs); retry the transaction"
    )]
    TxnSnapshotTooOld { age_ms: u64, limit_ms: u64 },

    #[error("CRDT delta pre-validation rejected: {constraint} — {reason}")]
    RejectedPrevalidation { constraint: String, reason: String },

    /// Nothing was applied; the identical frame is expected to succeed once
    /// a transient precondition resolves. Distinct from
    /// [`Self::RejectedPrevalidation`]/[`Self::RejectedConstraint`], which
    /// are permanent — a retry-owning caller must surface this as retryable.
    #[error("write refused without applying, retry the same frame: {reason}")]
    RetryableRefusal { reason: String },

    #[error("append-only violation on {collection}: {detail}")]
    AppendOnlyViolation { collection: String, detail: String },

    #[error("balance violation on {collection}: {detail}")]
    BalanceViolation { collection: String, detail: String },

    /// A materialized-sum binding's join key names no row in the target
    /// collection. Fails the statement rather than skipping the row — a
    /// skipped row would count toward `VERIFY_BALANCE`'s recomputed sum but
    /// never the stored balance, making the feature report itself broken.
    #[error(
        "materialized sum target not found: no row in '{target_collection}' has primary key \
         '{join_value}', referenced by join column '{join_column}'"
    )]
    MaterializedSumTargetNotFound {
        target_collection: String,
        join_column: String,
        join_value: String,
    },

    /// A plan reached the write path carrying no target surrogate a fold
    /// requires. Distinct from [`Self::MaterializedSumTargetNotFound`] (a
    /// user-statement verdict): this is a system defect, not a missing row.
    #[error(
        "materialized sum resolution missing: the plan carries no target row in \
         '{target_collection}' for join value '{join_value}' of join column '{join_column}', \
         which the rows it is writing require"
    )]
    MaterializedSumResolutionMissing {
        target_collection: String,
        join_column: String,
        join_value: String,
    },

    #[error("period locked on {collection}: {detail}")]
    PeriodLocked { collection: String, detail: String },

    /// A period-lock reference row exists but does not carry the
    /// configured `status_column` — a misconfigured column name, not a
    /// locked period.
    #[error(
        "period lock on {collection} misconfigured: reference table '{ref_table}' row \
         '{row_identity}' has no column '{status_column}'"
    )]
    PeriodLockMisconfigured {
        collection: String,
        ref_table: String,
        status_column: String,
        row_identity: String,
    },

    #[error("retention violation on {collection}: {detail}")]
    RetentionViolation { collection: String, detail: String },

    #[error("legal hold active on {collection}: {detail}")]
    LegalHoldActive { collection: String, detail: String },

    #[error("state transition violation on {collection}: {detail}")]
    StateTransitionViolation { collection: String, detail: String },

    #[error("transition check violation on {collection}: {detail}")]
    TransitionCheckViolation { collection: String, detail: String },

    #[error("type guard violation on {collection}: {detail}")]
    TypeGuardViolation { collection: String, detail: String },

    #[error("type mismatch on {collection} key {key}: {detail}")]
    TypeMismatch {
        collection: String,
        key: String,
        detail: String,
    },

    #[error("insufficient balance on {collection} key {key}: {detail}")]
    InsufficientBalance {
        collection: String,
        key: String,
        detail: String,
    },

    #[error("rate limit exceeded for {gate}: {detail}")]
    RateExceeded {
        gate: String,
        detail: String,
        retry_after_ms: u64,
    },

    // --- Read path errors ---
    #[error("collection {collection} not found for tenant {tenant_id}")]
    CollectionNotFound {
        tenant_id: TenantId,
        collection: String,
    },

    #[error("document {document_id} not found in {collection}")]
    DocumentNotFound {
        collection: String,
        document_id: String,
    },

    #[error(
        "collection '{collection}' is soft-deleted for tenant {tenant_id}; \
         UNDROP before {retention_expires_at_ns} ns"
    )]
    CollectionDeactivated {
        tenant_id: TenantId,
        collection: String,
        retention_expires_at_ns: u64,
    },

    // --- Routing errors ---
    #[error("vshard admission queue for {vshard_id} is full (capacity {capacity})")]
    VShardAdmissionCapacityExceeded {
        vshard_id: VShardId,
        capacity: usize,
    },

    #[error("CRDT admission exhausted {attempts} stale-frontier retries on {vshard_id}")]
    CrdtAdmissionRetriesExhausted {
        vshard_id: VShardId,
        attempts: usize,
    },

    #[error("CRDT admission rejected an invalid plan: {reason}")]
    CrdtAdmissionInvalidPlan { reason: &'static str },

    #[error("CRDT admission rejects caller-supplied frontier fences")]
    CrdtAdmissionCallerFence,

    #[error("CRDT Apply requires the serialized admission boundary")]
    CrdtApplyRequiresAdmission,

    #[error("CRDT Apply is not supported inside explicit transactions")]
    CrdtApplyForbiddenInTransaction,

    /// A statement that applies at once and cannot be rolled back ran
    /// inside an explicit transaction block. SQLSTATE 25001.
    #[error("{statement} cannot run inside a transaction block")]
    NotInTransactionBlock { statement: String },

    /// A write ran inside a read-only transaction. SQLSTATE 25006.
    #[error("cannot execute {statement} in a read-only transaction")]
    ReadOnlyTransaction { statement: String },

    #[error("CRDT admission timed out on {vshard_id} after {timeout_ms}ms")]
    CrdtAdmissionTimeout {
        vshard_id: VShardId,
        timeout_ms: u64,
    },

    #[error("vshard {vshard_id} has no serving leader")]
    NoLeader { vshard_id: VShardId },

    #[error("not leader for vshard {vshard_id}; leader is node {leader_node} at {leader_addr}")]
    NotLeader {
        vshard_id: VShardId,
        leader_node: u64,
        leader_addr: String,
        /// The Raft term `leader_node` is known at, `0` when the source knows
        /// no term. A routing hint takes it only above the term it holds.
        leader_term: u64,
    },

    /// Refuses non-colocated cross-collection writes to prevent wrong reads.
    #[error(
        "cross-collection {op} requires source '{source_collection}' and target \
         '{target_collection}' on the same core; they map to different cores \
         (co-location/source-shipping not yet supported) — refusing to run rather \
         than return a silently wrong result"
    )]
    CrossCollectionNotColocated {
        op: &'static str,
        source_collection: String,
        target_collection: String,
    },

    /// Write refused on a `Shadowed`/`Materializing` clone. `reason` names
    /// which case: the engine has no copy-up/tombstone module at all, or it
    /// has one but this write's shape is outside its point-op protocol.
    #[error(
        "collection '{collection}' (engine '{engine}') {reason}; run \
         `ALTER DATABASE {database} MATERIALIZE` before writing to it"
    )]
    CloneWriteRequiresMaterialize {
        collection: String,
        engine: String,
        database: String,
        reason: &'static str,
    },

    // --- Client input errors ---
    #[error("bad request: {detail}")]
    BadRequest { detail: String },

    /// RESTORE targeted `expected` but the envelope belongs to `actual`.
    #[error(
        "backup tenant mismatch: RESTORE targeted tenant {expected} but this envelope \
         belongs to tenant {actual}; restore tenant {expected}'s own backup, or target \
         tenant {actual} instead"
    )]
    BackupTenantMismatch { expected: u64, actual: u64 },

    /// The envelope did not decrypt under this server's configured backup KEK.
    /// Never carries key material or a fingerprint/hash.
    #[error(
        "wrong backup KEK: this envelope was not encrypted with the key at this \
         server's configured backup_encryption.key_path; verify the key file matches \
         the one used when this backup was created"
    )]
    BackupKeyMismatch,

    #[error("quota overcommit on field '{field}': {detail}")]
    QuotaOvercommit { field: String, detail: String },

    #[error("query plan error: {detail}")]
    PlanError { detail: String },

    /// An RLS write policy or a permission tree governs the target, and
    /// this operation cannot be judged against it. The same plan is refused
    /// the same way every time, so the refusal is final. Clients see it as a
    /// plan error.
    #[error("query plan error: {detail}")]
    PolicyUnenforceable { detail: String },

    /// A statement asked for a SQL feature this server does not implement.
    /// Propagated from a planner refusal such as
    /// `SqlError::SequencePerRowUnsupported`; the pgwire layer renders this
    /// as SQLSTATE `0A000` (feature_not_supported), so a client stops rather
    /// than retries.
    #[error("{detail}")]
    FeatureNotSupported { detail: String },

    /// A function call in a query names no registered scalar, aggregate, or
    /// window function. Propagated from `SqlError::UndefinedFunction`; the
    /// pgwire layer renders this as SQLSTATE `42883` (undefined_function).
    #[error("function {name}(...) does not exist")]
    UndefinedFunction { name: String },

    /// A statement named a database object that does not exist — a sequence,
    /// most commonly. Propagated from `SqlError::UndefinedObject`; the pgwire
    /// layer renders this as SQLSTATE `42704` (undefined_object).
    #[error("{kind} \"{name}\" does not exist")]
    UndefinedObject { kind: &'static str, name: String },

    /// A `SEARCH ... USING VECTOR` or vector-index-requiring query named a
    /// collection and column that have no vector index. Rendered as SQLSTATE
    /// `42704` (`undefined_object`) with a `CREATE VECTOR INDEX` hint.
    #[error("vector index on '{collection}' ({column}) does not exist")]
    VectorIndexNotFound { collection: String, column: String },

    /// An object exists but a prerequisite step has not run, such as `currval`
    /// before this session called `nextval`. Propagated from
    /// `SqlError::ObjectNotInPrerequisiteState`; the pgwire layer renders this
    /// as SQLSTATE `55000` (object_not_in_prerequisite_state).
    #[error("{detail}")]
    ObjectNotInPrerequisiteState { object: String, detail: String },

    /// A statement the named object's kind does not take, such as a write to
    /// a read-only continuous aggregate. Propagated from
    /// `SqlError::WrongObjectType`; the pgwire layer renders this as SQLSTATE
    /// `42809` (wrong_object_type).
    #[error("{detail}")]
    WrongObjectType { detail: String },

    /// A column reference resolved against no relation, output alias, or
    /// synthetic column in scope. Propagated from `SqlError::UnknownColumn`;
    /// the pgwire layer renders it as SQLSTATE `42703` (undefined_column).
    #[error("column \"{column}\" does not exist")]
    UndefinedColumn { column: String },

    /// The column argument of a full-text search cannot serve it. Propagated
    /// from `SqlError::TextColumn` or the Data-Plane `ErrorCode::TextColumn`.
    /// The pgwire layer renders `fault.sqlstate()`.
    #[error("{}", fault.describe(collection, column))]
    TextColumn {
        collection: String,
        column: String,
        fault: nodedb_types::text_search::TextColumnFault,
    },

    /// A bare column name resolved against more than one relation in scope.
    /// Propagated from `SqlError::AmbiguousColumn`; the pgwire layer renders
    /// it as SQLSTATE `42702` (ambiguous_column).
    #[error("column reference \"{column}\" is ambiguous")]
    AmbiguousColumn { column: String },

    /// A grouped SELECT list read a column that is neither a GROUP BY key
    /// nor inside an aggregate. Propagated from `SqlError::UngroupedColumn`;
    /// the pgwire layer renders it as SQLSTATE `42803` (grouping_error).
    #[error(
        "column \"{column}\" must appear in the GROUP BY clause or be used in an \
         aggregate function"
    )]
    UngroupedColumn { column: String },

    /// An aggregate call sat in a clause that runs before the rows group,
    /// such as WHERE or GROUP BY. Propagated from
    /// `SqlError::AggregateInClause`. The pgwire layer renders it as
    /// SQLSTATE `42803` (grouping_error).
    #[error("aggregate functions are not allowed in {clause}")]
    AggregateInClause { clause: &'static str },

    /// A clause named a column or expression it cannot take, such as
    /// `DISTINCT ON` keys that do not match the leftmost ORDER BY keys.
    /// Propagated from `SqlError::InvalidColumnReference`. The pgwire layer
    /// renders it as SQLSTATE `42P10` (invalid_column_reference), with
    /// `secondary` as its DETAIL line when present.
    #[error("{detail}")]
    InvalidColumnReference {
        detail: String,
        secondary: Option<String>,
    },

    /// A comparison of two typed operands whose types have no operator
    /// between them, such as `integer = boolean`. Propagated from
    /// `SqlError::UndefinedOperator`. The pgwire layer renders it as
    /// SQLSTATE `42883` (undefined_function).
    #[error("{detail}")]
    UndefinedOperator { detail: String },

    /// A clause named a FROM-clause entry outside its scope. Propagated from
    /// `SqlError::InvalidFromReference`. The pgwire layer renders it as
    /// SQLSTATE `42P01` (undefined_table).
    #[error("invalid reference to FROM-clause entry for table \"{table}\"")]
    InvalidFromReference { table: String },

    /// A write body carried a field the collection's strict schema does not
    /// declare. The same condition the planner reports as an unknown column,
    /// detected at encode time for the transports that bypass the planner:
    /// the native client, `COPY FROM`, and CRDT delta merge.
    #[error("column \"{column}\" of collection \"{collection}\" does not exist")]
    UnknownStrictField { collection: String, column: String },

    /// A write body named a strict tuple's reserved valid-time slot. The
    /// interval comes from `_ts_valid_from` and `_ts_valid_until`, never
    /// from a body field.
    #[error(
        "column \"{column}\" of collection \"{collection}\" is reserved: set the valid \
         interval through _ts_valid_from and _ts_valid_until"
    )]
    ReservedStrictField { collection: String, column: String },

    /// Expression evaluation divided or took a modulus by zero. Rendered as
    /// SQLSTATE `22012` (division_by_zero) at the pgwire layer.
    #[error("division by zero")]
    DivisionByZero,

    /// A function received an argument it cannot compute on: vectors of
    /// different dimensions, an argument of the wrong type, a malformed
    /// JSONPath. `detail` names the function and the value. Rendered as
    /// SQLSTATE `22000` (data_exception) at the pgwire layer.
    #[error("{detail}")]
    DataException { detail: String },

    /// `ln` or `log` of zero or a negative number. Rendered as SQLSTATE
    /// `2201E` (invalid_argument_for_logarithm) at the pgwire layer.
    #[error("{detail}")]
    InvalidArgumentForLogarithm { detail: String },

    /// Zero to a negative power, a negative number to a non-integer power,
    /// or the square root of a negative number. Rendered as SQLSTATE
    /// `2201F` (invalid_argument_for_power_function) at the pgwire layer.
    #[error("{detail}")]
    InvalidArgumentForPowerFunction { detail: String },

    /// A geometry's SRID differs from the SRID of the spatial index it
    /// writes to or queries. The index SRID is fixed by its first entry, and
    /// no implicit transform runs. Rendered as SQLSTATE `22000`
    /// (data_exception) at the pgwire layer.
    #[error(
        "spatial index on {collection}.{field} is SRID {index_srid}; geometry is SRID {row_srid}"
    )]
    MixedSrid {
        collection: String,
        field: String,
        index_srid: u32,
        row_srid: u32,
    },

    /// A geometry names an SRID no CRS defines, or one a user dropped.
    /// Rendered as SQLSTATE `22000` (data_exception) at the pgwire layer.
    #[error("{source}")]
    UnknownSrid {
        #[from]
        source: nodedb_crs::UnknownSrid,
    },

    /// A value does not fit its numeric type: an integer past a column's
    /// declared width, a float that overflows `REAL`, a literal past the exact
    /// numeric range, or arithmetic that overflows. Rendered as SQLSTATE
    /// `22003` (numeric_value_out_of_range) at the pgwire layer.
    #[error("{detail}")]
    NumericValueOutOfRange { detail: String },

    /// Text does not parse as the type of the column it is written to.
    /// `detail` names the column, the text and the type. Rendered as
    /// SQLSTATE `22P02` (invalid_text_representation) at the pgwire layer.
    #[error("{detail}")]
    InvalidTextRepresentation { detail: String },

    /// A value of the wrong kind for the column it is written to: an array
    /// for a `BOOL`, a fractional number for an `INT`. `detail` names the
    /// column, the value and the type. Rendered as SQLSTATE `42804`
    /// (datatype_mismatch) at the pgwire layer.
    #[error("{detail}")]
    DatatypeMismatch { detail: String },

    /// Text does not parse as the `TIMESTAMP` or `TIMESTAMPTZ` it is written
    /// to. `detail` names the column, the text and the type. Rendered as
    /// SQLSTATE `22007` (invalid_datetime_format) at the pgwire layer.
    #[error("{detail}")]
    InvalidDatetimeFormat { detail: String },

    /// An instant outside the range a `TIMESTAMP` or `TIMESTAMPTZ` holds.
    /// `detail` names the column, the value and the type. Rendered as
    /// SQLSTATE `22008` (datetime_field_overflow) at the pgwire layer.
    #[error("{detail}")]
    DatetimeFieldOverflow { detail: String },

    /// A scalar subquery used as an expression returned more than one row.
    /// Rendered as SQLSTATE `21000` (cardinality_violation) at the pgwire
    /// layer.
    #[error("{detail}")]
    CardinalityViolation { detail: String },

    /// A LIMIT/OFFSET/FETCH bound did not resolve to `[0, usize::MAX]`.
    /// The pgwire layer renders it as SQLSTATE `2201W`.
    #[error("invalid {clause} value: {value}")]
    InvalidLimitValue { clause: &'static str, value: String },

    /// Retried within `PLAN_RETRY_BUDGET`; every path renders this wording from `Display`.
    #[error("schema changed during execution ({descriptor}); please retry")]
    RetryableSchemaChanged { descriptor: String },

    /// Leader-change overwrite; callers must re-propose to avoid false success.
    #[error(
        "raft entry at group {group_id} index {log_index} was overwritten by leader change; retry needed"
    )]
    RetryableLeaderChange { group_id: u64, log_index: u64 },

    /// The entry at the proposer's index committed, but a snapshot install on
    /// this node covered it before it applied here. The statement's result
    /// was never produced on this node. Never retried: a re-proposal applies
    /// the write a second time.
    #[error(
        "raft entry at group {group_id} index {log_index} committed, but its result could not be \
         returned: a snapshot install covered it on this node. Do not retry the statement; \
         a retry applies the write again. Read the data to see its effect"
    )]
    CommittedResultUnavailable { group_id: u64, log_index: u64 },

    /// A snapshot install on this node covered the proposer's index, and the
    /// snapshot does not name which proposal committed there. The write
    /// either committed or was overwritten. Never retried blindly: a retry of
    /// a committed write applies it a second time.
    #[error(
        "raft entry at group {group_id} index {log_index}: the outcome of this write is unknown. \
         A snapshot install covered it on this node and does not name the proposal that \
         committed there. Read the data to check whether the write applied before any retry"
    )]
    ProposalOutcomeUnknown { group_id: u64, log_index: u64 },

    /// A Raft group has no reachable majority of its voters, so nothing can
    /// commit in it. The operation that needed it applied nothing. It succeeds
    /// once enough of `unreachable` rejoin.
    #[error(
        "raft group {group_id} has no reachable quorum: voters {voters:?}, unreachable \
         {unreachable:?}; nothing was applied. Retry once a majority of its voters is reachable"
    )]
    GroupQuorumUnavailable {
        group_id: u64,
        voters: Vec<u64>,
        unreachable: Vec<u64>,
    },

    /// RESTORE's staleness guard found no replica of a data group that
    /// reported the tenant's write marks before the statement deadline. The
    /// restore cannot prove it is not stale, so it applied nothing.
    /// `refused_by` lists the nodes that answered that they do not replicate
    /// the group.
    #[error(
        "restore: no replica of raft group {group_id} reported the tenant's write marks before \
         the statement deadline (nodes that do not replicate it: {refused_by:?}); nothing was \
         restored. Retry once the group's placement settles"
    )]
    GroupMarksUnavailable { group_id: u64, refused_by: Vec<u64> },

    /// A database backup found no node holding the capture its cut barrier
    /// took in `group_id`: the group's leadership moved between the barrier's
    /// apply and the collection. Nothing was written.
    #[error(
        "database backup: no node holds the capture of raft group {group_id} at the backup's \
         cut; its leadership moved before the backup collected it. Retry the backup"
    )]
    BackupCaptureMoved { group_id: u64 },

    /// The metadata group has no leader to take a proposal right now. Nothing
    /// was proposed. An election, a leadership transfer, a stale leader or an
    /// unreachable leader causes it. Callers can wait it out and re-propose.
    #[error("metadata raft group has no reachable leader; retry needed")]
    MetadataLeaderUnavailable,

    /// The metadata group left this node before it applied the entry this
    /// node proposed at `log_index`. The entry's outcome is unknown, so no
    /// caller re-proposes it blindly.
    #[error(
        "metadata entry at log index {log_index}: the metadata raft group left this node before \
         it applied the entry; its outcome is unknown. Check the catalog before any retry"
    )]
    MetadataGroupGone { log_index: u64 },

    /// Another owner took the DDL preparation lease before the DDL this node
    /// proposed at `log_index` applied. Its apply skipped the DDL, so
    /// nothing changed and the client can retry the statement.
    #[error(
        "metadata DDL at log index {log_index} was superseded: the DDL preparation lease moved to \
         another owner before it applied; nothing changed. Retry the statement"
    )]
    MetadataDdlSuperseded { log_index: u64 },

    /// A statement cannot be planned yet: this node's roles, grants, policies
    /// or permission trees may be behind a change already acknowledged, and
    /// did not catch up before the deadline. Nothing ran; the client retries.
    #[error("authorization state is not current on this node: {detail}; retry")]
    AuthorizationStateBehind { detail: String },

    /// A linearizable read of `group_id` cannot be served here: no read index
    /// was confirmed, or this node did not apply through it, before the
    /// deadline. Nothing was read; the client retries.
    #[error("raft group {group_id} cannot serve a linearizable read here: {detail}; retry")]
    LinearizableReadRefused { group_id: u64, detail: String },

    #[error("execution limit exceeded: {detail}")]
    ExecutionLimitExceeded { detail: String },

    #[error("operation limit exceeded: {limit_name} = {value} exceeds cap {max}")]
    LimitExceeded {
        limit_name: &'static str,
        value: u64,
        max: u64,
    },

    // --- Infrastructure errors ---
    #[error("WAL error: {0}")]
    Wal(#[from] nodedb_wal::WalError),

    /// WAL hit an unrecoverable fault (such as `OutOfSpace`, `DurabilityLost`,
    /// or `Sealed`) and latched read-only until restart.
    #[error("WAL is read-only until restart: {detail}")]
    WalReadOnly { detail: String },

    #[error("dispatch error: {detail}")]
    Dispatch { detail: String },

    /// The bridge dispatcher refused a request at a capacity limit. Nothing
    /// was enqueued, so the caller retries once capacity frees.
    #[error("dispatch refused at capacity: {scope}; the request was not enqueued and is retryable")]
    DispatchCapacity {
        scope: super::dispatch_capacity::DispatchCapacityScope,
    },

    #[error("storage error ({engine}): {detail}")]
    Storage { engine: String, detail: String },

    #[error("cold storage error: {detail}")]
    ColdStorage { detail: String },

    #[error("serialization error ({format}): {detail}")]
    Serialization { format: String, detail: String },

    #[error("codec error: {detail}")]
    Codec { detail: String },

    #[error("segment corrupted: {detail}")]
    SegmentCorrupted { detail: String },

    #[error("memory budget exhausted for engine {engine}")]
    MemoryExhausted { engine: String },

    /// Emergency memory pressure; reject and retry as SQLSTATE `53200`.
    #[error("backpressure: engine {engine} is at Emergency pressure; retry later")]
    Backpressure { engine: nodedb_mem::EngineId },

    #[error("CRDT engine error: {0}")]
    Crdt(#[from] nodedb_crdt::CrdtError),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("configuration error: {detail}")]
    Config { detail: String },

    #[error("encryption error: {detail}")]
    Encryption { detail: String },

    #[error("bridge error: {detail}")]
    Bridge { detail: String },

    #[error("version compatibility: {detail}")]
    VersionCompat { detail: String },

    /// A snapshot restore targeted a data directory that holds entries.
    #[error(
        "restore target {} is not empty; restore into an empty or absent data directory",
        path.display()
    )]
    RestoreTargetNotEmpty { path: std::path::PathBuf },

    /// A RESTORE TENANT's recomputed row counts or digests differ from the
    /// backup's, for every collection in `mismatches`. In the destination
    /// phase the restore wrote its rows and does not roll them back.
    #[error(
        "{}",
        nodedb_types::backup_envelope::verification_failure_message(phase, mismatches)
    )]
    RestoreVerificationFailed {
        phase: nodedb_types::backup_envelope::VerificationPhase,
        mismatches: Vec<nodedb_types::backup_envelope::VerificationMismatch>,
    },

    #[error("internal error: {detail}")]
    Internal { detail: String },

    /// A response-shaping failure from the protocol-neutral shaping layer
    /// (`response_shape::compose`). Carries its own numeric code and message
    /// so every protocol classifies it exactly like the direct-`NodeDbError`
    /// call sites do, instead of collapsing it into a generic internal error.
    /// Boxed: `NodeDbError` carries a message, details and a cause chain,
    /// and inlining it would grow every `Result<_, Error>` on the hot path.
    #[error(transparent)]
    Shaping(Box<nodedb_types::NodeDbError>),

    /// Remote typed error preserves its transmitted classification.
    #[error("remote error [{code}]: {message}")]
    RemoteTyped {
        code: nodedb_types::error::ErrorCode,
        message: String,
    },

    #[error(
        "descriptor version anomaly for '{descriptor}': replicated version {carried} \
         is inconsistent with local prior {prior} (expected {prior} or prior+1)"
    )]
    DescriptorVersionAnomaly {
        descriptor: String,
        carried: u64,
        prior: u64,
    },

    /// A collection row reached the catalog with no incarnation. Every writer
    /// stamps the row first, so the catalog refuses it rather than commit a
    /// row no write can route by.
    #[error(
        "collection '{name}' (database {database_id}, tenant {tenant_id}) carries no \
         incarnation; the catalog refuses an unstamped collection row"
    )]
    CollectionUnstamped {
        database_id: u64,
        tenant_id: u64,
        name: String,
    },

    /// A CRDT constraint install met a constraint that does not name the
    /// stored form of its own database. The validator keeps its prior set.
    /// The catalog derives every set, so this is a broken invariant.
    #[error(
        "constraint install under '{install_key}' refused: {refusal}. Every name must be \
         the stored name of the install key's database"
    )]
    ConstraintScope {
        install_key: String,
        refusal: super::constraint_scope::ConstraintScopeRefusal,
    },

    /// A `catalog_entry::apply_to` call left redb with a `Put*` primary row
    /// with no matching `StoredOwner`, or vice versa. Fails closed rather
    /// than persisting the orphan for the next boot verifier to find.
    #[error("catalog_entry::apply_to({entry_kind}) left an orphaned catalog row: {detail}")]
    CatalogIntegrityViolation { entry_kind: String, detail: String },

    /// Typed Data-Plane error preserves deterministic cross-plane classification.
    #[error("data plane error: {0:?}")]
    DataPlane(crate::bridge::envelope::ErrorCode),

    #[error("promql error: {0}")]
    Promql(#[from] crate::control::promql::PromqlError),

    /// DROP/PURGE has catalog dependents; `CASCADE` is required.
    #[error(
        "cannot drop {root_kind} '{root_name}' for tenant {tenant_id}: \
         {dependent_count} dependent object(s) exist; use CASCADE to drop them atomically"
    )]
    DependentObjectsExist {
        tenant_id: u64,
        root_kind: &'static str,
        root_name: String,
        dependent_count: usize,
        dependents: Vec<(String, String)>,
    },

    /// A DROP ROLE refused: users still hold the custom role, or other
    /// roles inherit from it.
    #[error("role \"{role}\" cannot be dropped because {dependents}")]
    RoleInUse {
        role: String,
        dependents: crate::control::security::role_assignment::RoleDependents,
    },

    /// Cascade graph cycle or depth cap blocks mutation.
    #[error(
        "cascade cycle or depth limit ({depth}) exceeded while enumerating \
         dependents of '{root}' for tenant {tenant_id}"
    )]
    CascadeCycle {
        tenant_id: u64,
        root: String,
        depth: usize,
    },

    /// Cross-shard Calvin writes require auto-commit.
    #[error(
        "cross-shard write inside explicit transaction block is not supported. \
         Calvin cross-shard atomicity requires auto-commit (single-statement). \
         Options: 1) Remove BEGIN/COMMIT to use auto-commit. \
         2) SET cross_shard_txn = 'best_effort_non_atomic' for non-atomic dispatch."
    )]
    CrossShardInExplicitTransaction,

    /// The Calvin sequencer inbox is not set on this node. `start_raft` sets
    /// it during boot, before any listener opens, so a running server never
    /// returns this. A `SharedState` that never ran `start_raft` does.
    #[error(
        "the Calvin sequencer is not running on this node; \
         cross-shard transactions are refused until cluster startup completes"
    )]
    SequencerUnavailable,

    /// Active-session capacity reached.
    #[error("session cap ({cap}) exceeded — rejecting new login")]
    SessionCapExceeded { cap: usize },

    /// Per-user active connection capacity reached (`auth.max_connections_per_user`).
    #[error("max_connections_per_user ({cap}) exceeded — rejecting new login")]
    UserConnectionCapExceeded { cap: usize },

    /// Session closed because the per-database idle timeout elapsed.
    #[error("session closed: idle timeout exceeded")]
    SessionIdleTimeout,

    /// Session closed because the OIDC token expired.
    #[error("session closed: OIDC token expired")]
    SessionTokenExpired,

    /// Session closed because the OIDC token was revoked.
    #[error("session closed: OIDC token revoked")]
    SessionTokenRevoked,

    /// Session terminated by an administrator via `KILL SESSION` DDL.
    #[error("session terminated by administrator")]
    SessionKilledByAdmin,

    /// Session closed because the associated user was dropped.
    #[error("session closed: user account was dropped")]
    SessionUserDropped,

    /// OIDC provider tenant is absent or unreadable.
    #[error("OIDC token rejected: authenticated provider tenant is unavailable")]
    OidcProviderTenantUnavailable { tenant_id: u64 },

    /// An external identity (JWT or OIDC bearer) resolved to a custom role
    /// that is not defined in its provider-bound tenant. The login is
    /// refused: an identity holding an undefined role would hold nothing.
    #[error(
        "external identity '{subject}' claims role \"{role}\", which is not defined in tenant {tenant_id}"
    )]
    ExternalRoleUndefined {
        subject: String,
        role: String,
        tenant_id: u64,
    },

    /// OIDC bearer token rejected: claim mapping produced no default database.
    #[error("OIDC token rejected: claim mapping produced no default database for subject '{sub}'")]
    OidcNoDefaultDatabase { sub: String },

    /// Vector insert or index rejected: the vector dimension exceeds the
    /// tenant's `max_vector_dim` quota.
    #[error("vector dimension {dim} exceeds tenant quota max_vector_dim={limit}")]
    TenantVectorDimExceeded { dim: u32, limit: u32 },

    /// Graph traversal rejected: the requested depth exceeds the tenant's
    /// `max_graph_depth` quota.
    #[error("graph traversal depth {depth} exceeds tenant quota max_graph_depth={limit}")]
    TenantGraphDepthExceeded { depth: u32, limit: u32 },

    /// A write was refused because the database or tenant stores `used` bytes
    /// against a `max_storage_bytes` limit of `limit`.
    #[error(
        "storage quota exceeded for {scope}: {used} bytes stored, limit {limit} bytes. \
         Delete data or raise max_storage_bytes"
    )]
    StorageQuotaExceeded {
        scope: String,
        used: u64,
        limit: u64,
    },

    /// A GRANT ROLE would create a cycle in the role inheritance graph.
    /// Enforced at write time so `resolve_inheritance` needs no runtime check.
    #[error(
        "role inheritance cycle: granting '{parent}' as parent of '{child}' would create a cycle"
    )]
    RoleInheritanceCycle { child: String, parent: String },

    /// A GRANT ROLE would push the inheritance chain past
    /// `MAX_ROLE_INHERITANCE_DEPTH`. Rejected at catalog-write time.
    #[error("role inheritance depth {depth} exceeds the maximum allowed depth of {limit}")]
    RoleInheritanceDepthExceeded { depth: usize, limit: usize },

    /// An optimistic (OLLP) retry loop exhausted its budget. `cause` names why,
    /// so a loop that never got admitted is not reported as predicate drift.
    #[error("optimistic retry gave up after {retries} attempts: {cause}")]
    OllpExhausted {
        retries: u8,
        cause: super::ollp::OllpExhaustedCause,
    },

    /// Unpromoted mirrors are read-only.
    #[error("database '{database}' is a read-only mirror; promote it before writing")]
    MirrorReadOnly { database: String },

    /// A write committed on a source, and a sync mirror did not confirm it in
    /// time. The row stays on the source.
    #[error(
        "the write committed on database '{database}', and its sync mirror did not confirm it \
         within {waited_ms} ms; do not retry it as a failed write"
    )]
    MirrorSyncTimeout { database: String, waited_ms: u64 },

    /// A strong-consistency read was attempted on a mirror database. Mirrors
    /// aren't the Raft leader for the source's commit log.
    #[error(
        "database '{database}' is a mirror; redirect strong reads to source cluster \
         '{source_cluster}', or read at 'eventual' or 'bounded_staleness:<secs>': set \
         default_read_consistency on pgwire and native, or the read_consistency field on HTTP \
         and WebSocket"
    )]
    StaleReadNotLeader {
        database: String,
        source_cluster: String,
        /// Human-readable detail including actual lag if available.
        detail: String,
    },

    /// A DDL error with its own SQLSTATE, code, details and cause. A DDL step
    /// that fails at COMMIT, after its statement returned, reports through it
    /// with the class the statement reports in autocommit. Boxed, so the
    /// variant adds one pointer to `Error`.
    #[error("{}", .0.message)]
    Ddl(Box<crate::control::server::shared::ddl::DdlError>),
}

/// Result alias for NodeDB operations.
pub type Result<T> = std::result::Result<T, Error>;

impl From<nodedb_types::NodeDbError> for Error {
    fn from(error: nodedb_types::NodeDbError) -> Self {
        Error::Shaping(Box::new(error))
    }
}

impl From<crate::control::server::shared::ddl::DdlError> for Error {
    fn from(error: crate::control::server::shared::ddl::DdlError) -> Self {
        Error::Ddl(Box::new(error))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_display_constraint() {
        let e = Error::RejectedConstraint {
            collection: "users".into(),
            constraint: "users_email_unique".into(),
            detail: "duplicate email".into(),
        };
        assert!(e.to_string().contains("constraint violation"));
        assert!(e.to_string().contains("users"));
    }

    #[test]
    fn error_display_deadline() {
        let e = Error::DeadlineExceeded {
            request_id: RequestId::new(42),
        };
        assert!(e.to_string().contains("req:42"));
        assert!(e.to_string().contains("deadline"));
    }

    #[test]
    fn crdt_error_converts() {
        let crdt_err = nodedb_crdt::CrdtError::ConstraintViolation {
            constraint: "test".into(),
            collection: "col".into(),
            detail: "detail".into(),
        };
        let e: Error = crdt_err.into();
        assert!(matches!(e, Error::Crdt(_)));
    }

    #[test]
    fn internal_error_to_nodedb_error() {
        let e = Error::Wal(nodedb_wal::WalError::Sealed);
        let public: nodedb_types::error::NodeDbError = e.into();
        assert!(public.is_storage());
        assert!(public.to_string().contains("NDB-4100"));
    }

    #[test]
    fn constraint_to_nodedb_error() {
        let e = Error::RejectedConstraint {
            collection: "users".into(),
            constraint: "unique_email".into(),
            detail: "dup".into(),
        };
        let public: nodedb_types::error::NodeDbError = e.into();
        assert!(public.is_constraint_violation());
    }

    #[test]
    fn io_error_to_nodedb_error() {
        let e = Error::Io(std::io::Error::new(std::io::ErrorKind::NotFound, "gone"));
        let public: nodedb_types::error::NodeDbError = e.into();
        assert!(public.is_storage());
    }
}
