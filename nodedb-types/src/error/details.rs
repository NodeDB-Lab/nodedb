// SPDX-License-Identifier: Apache-2.0

//! Machine-matchable structured error details.

use serde::{Deserialize, Serialize};

/// Structured error details for programmatic matching.
///
/// Clients match on the variant to determine the error category, then
/// extract structured fields. The `message` on [`crate::error::NodeDbError`]
/// carries the human-readable explanation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ErrorDetails {
    // Write path
    #[serde(rename = "constraint_violation")]
    ConstraintViolation {
        collection: String,
        /// The constraint kind (`"not_null"`, `"unique"`, ...). Drives
        /// SQLSTATE selection (23502 vs 23505) on every hop, local or remote.
        /// Named `constraint`, not `kind`, because the enum's own
        /// `#[serde(tag = "kind")]` already owns that JSON key.
        constraint: String,
    },
    #[serde(rename = "write_conflict")]
    WriteConflict {
        collection: String,
        document_id: String,
    },
    #[serde(rename = "deadline_exceeded")]
    DeadlineExceeded,
    #[serde(rename = "prevalidation_rejected")]
    PrevalidationRejected { constraint: String },
    #[serde(rename = "append_only_violation")]
    AppendOnlyViolation { collection: String },
    #[serde(rename = "balance_violation")]
    BalanceViolation { collection: String },
    #[serde(rename = "period_locked")]
    PeriodLocked { collection: String },
    #[serde(rename = "period_lock_misconfigured")]
    PeriodLockMisconfigured {
        collection: String,
        ref_table: String,
        status_column: String,
    },
    #[serde(rename = "state_transition_violation")]
    StateTransitionViolation { collection: String },
    #[serde(rename = "transition_check_violation")]
    TransitionCheckViolation { collection: String },
    #[serde(rename = "type_guard_violation")]
    TypeGuardViolation { collection: String },
    #[serde(rename = "retention_violation")]
    RetentionViolation { collection: String },
    #[serde(rename = "legal_hold_active")]
    LegalHoldActive { collection: String },
    #[serde(rename = "type_mismatch")]
    TypeMismatch { collection: String },
    #[serde(rename = "overflow")]
    Overflow { collection: String },
    #[serde(rename = "insufficient_balance")]
    InsufficientBalance { collection: String },
    #[serde(rename = "rate_exceeded")]
    RateExceeded { gate: String },
    /// A transaction rolled back for a reason other than a serialization
    /// conflict. `detail` names the reason. The client retries it.
    #[serde(rename = "transaction_rollback")]
    TransactionRollback { detail: String },
    /// The statement cannot run inside an explicit transaction block.
    /// `detail` names the statement or the refused operation.
    #[serde(rename = "active_sql_transaction")]
    ActiveSqlTransaction { detail: String },
    /// The transaction block is aborted. Every statement except ROLLBACK
    /// and ROLLBACK TO SAVEPOINT is refused until the block ends.
    #[serde(rename = "in_failed_sql_transaction")]
    InFailedSqlTransaction,
    /// The statement needs a transaction block, and none is open.
    #[serde(rename = "no_active_sql_transaction")]
    NoActiveSqlTransaction,
    /// The named savepoint does not exist in the transaction block.
    #[serde(rename = "invalid_savepoint_specification")]
    InvalidSavepointSpecification { savepoint: String },
    /// A transaction-control statement ran where the block state refuses it.
    /// `detail` names the statement or the refused state.
    #[serde(rename = "invalid_transaction_state")]
    InvalidTransactionState { detail: String },
    /// A write statement ran inside a read-only transaction.
    #[serde(rename = "read_only_sql_transaction")]
    ReadOnlySqlTransaction { detail: String },

    // Read path
    #[serde(rename = "collection_not_found")]
    CollectionNotFound { collection: String },
    /// The named database does not exist.
    #[serde(rename = "database_not_found")]
    DatabaseNotFound { database: String },
    #[serde(rename = "document_not_found")]
    DocumentNotFound {
        collection: String,
        document_id: String,
    },
    /// A named catalog object other than a collection or database was not
    /// found (type, role, index, alert, tenant, …).
    #[serde(rename = "undefined_object")]
    UndefinedObject { object: String },
    /// A named catalog object already exists under that name.
    #[serde(rename = "already_exists")]
    AlreadyExists { object: String },
    /// The target object exists but is not in a state that accepts this
    /// operation (locked, busy, mid-transition).
    #[serde(rename = "object_not_ready")]
    ObjectNotReady { object: String },
    /// A requested value/record does not exist, outside the
    /// collection/document shape of `DocumentNotFound`.
    #[serde(rename = "not_found")]
    NotFound { detail: String },
    /// A drop or revoke refused because other objects still depend on
    /// `object`. The message lists the dependents.
    #[serde(rename = "dependent_objects_exist")]
    DependentObjectsExist { object: String },
    #[serde(rename = "collection_draining")]
    CollectionDraining { collection: String },
    #[serde(rename = "collection_deactivated")]
    CollectionDeactivated {
        collection: String,
        /// Wall-clock nanoseconds when retention elapses and the
        /// collection becomes unrecoverable. Clients can render a
        /// human-readable countdown.
        retention_expires_at_ns: u64,
        /// Copy-pasteable SQL the user can run to restore the
        /// collection. Populated with the actual name, so the error
        /// is actionable without further lookup.
        undrop_hint: String,
    },

    // Query
    #[serde(rename = "plan_error")]
    PlanError { phase: String, detail: String },
    #[serde(rename = "sql_not_enabled")]
    SqlNotEnabled,
    /// A function call names no registered scalar/aggregate/window function.
    #[serde(rename = "undefined_function")]
    UndefinedFunction { name: String },
    /// A column reference names no column of any relation in scope.
    #[serde(rename = "undefined_column")]
    UndefinedColumn { column: String },
    /// A bare column name resolves against more than one relation in scope.
    #[serde(rename = "ambiguous_column")]
    AmbiguousColumn { column: String },
    /// Expression evaluation divided or took a modulus by zero.
    #[serde(rename = "division_by_zero")]
    DivisionByZero,
    /// A function received a value it cannot compute on. `detail` names
    /// the function and the offending value.
    #[serde(rename = "data_exception")]
    DataException { detail: String },
    /// A statement exceeded a server limit on its own size or depth.
    /// `detail` names the limit.
    #[serde(rename = "program_limit_exceeded")]
    ProgramLimitExceeded { detail: String },
    /// `ln` or `log` of zero or a negative number. `detail` is the full
    /// message.
    #[serde(rename = "invalid_argument_for_logarithm")]
    InvalidArgumentForLogarithm { detail: String },
    /// `sqrt` of a negative number, or `power` outside its domain. `detail`
    /// is the full message.
    #[serde(rename = "invalid_argument_for_power_function")]
    InvalidArgumentForPowerFunction { detail: String },
    /// Text that spells no value of the target type. `detail` is the full
    /// message.
    #[serde(rename = "invalid_text_representation")]
    InvalidTextRepresentation { detail: String },
    /// Text that spells no value of a date or time type. `detail` is the
    /// full message.
    #[serde(rename = "invalid_datetime_format")]
    InvalidDatetimeFormat { detail: String },
    /// A date or time field outside its range. `detail` is the full message.
    #[serde(rename = "datetime_field_overflow")]
    DatetimeFieldOverflow { detail: String },
    /// A value whose type the target type cannot hold. `detail` is the full
    /// message.
    #[serde(rename = "datatype_mismatch")]
    DatatypeMismatch { detail: String },
    /// A scalar subquery used as an expression returned more than one row.
    /// `detail` is the full message.
    #[serde(rename = "cardinality_violation")]
    CardinalityViolation { detail: String },
    /// A LIMIT/OFFSET/FETCH bound resolved outside `[0, usize::MAX]`.
    #[serde(rename = "invalid_limit_value")]
    InvalidLimitValue { clause: String, value: String },

    // Auth
    #[serde(rename = "authorization_denied")]
    AuthorizationDenied { resource: String },
    #[serde(rename = "auth_expired")]
    AuthExpired,
    /// Credentials were rejected. Carries nothing that tells a wrong
    /// password from an unknown user.
    #[serde(rename = "authentication_failed")]
    AuthenticationFailed,
    /// Tenant quota: vector dimension exceeds `max_vector_dim`.
    #[serde(rename = "tenant_vector_dim_exceeded")]
    TenantVectorDimExceeded { dim: u32, limit: u32 },
    /// Tenant quota: graph traversal depth exceeds `max_graph_depth`.
    #[serde(rename = "tenant_graph_depth_exceeded")]
    TenantGraphDepthExceeded { depth: u32, limit: u32 },

    // Protocol handshake
    #[serde(rename = "handshake_failed")]
    HandshakeFailed {
        /// Numeric error code sent by the server (0=BadMagic, 1=VersionMismatch, 2=Malformed).
        server_code: u8,
    },

    // Sync
    #[serde(rename = "sync_connection_failed")]
    SyncConnectionFailed,
    #[serde(rename = "sync_delta_rejected")]
    SyncDeltaRejected {
        compensation: Option<crate::sync::compensation::CompensationHint>,
    },
    #[serde(rename = "shape_subscription_failed")]
    ShapeSubscriptionFailed { shape_id: String },

    // Storage (opaque infrastructure)
    #[serde(rename = "storage")]
    Storage {
        component: String,
        op: String,
        detail: String,
    },
    #[serde(rename = "segment_corrupted")]
    SegmentCorrupted {
        segment_id: u64,
        corruption: String,
        detail: String,
    },
    #[serde(rename = "cold_storage")]
    ColdStorage {
        backend: String,
        op: String,
        detail: String,
    },
    #[serde(rename = "wal")]
    Wal { stage: String, detail: String },

    // Serialization
    #[serde(rename = "serialization")]
    Serialization { format: String },
    #[serde(rename = "codec")]
    Codec {
        codec: String,
        op: String,
        detail: String,
    },

    // Config
    #[serde(rename = "config")]
    Config,
    #[serde(rename = "bad_request")]
    BadRequest,

    // Cluster
    #[serde(rename = "no_leader")]
    NoLeader,
    #[serde(rename = "not_leader")]
    NotLeader { leader_addr: String },
    #[serde(rename = "migration_in_progress")]
    MigrationInProgress,
    #[serde(rename = "node_unreachable")]
    NodeUnreachable,
    #[serde(rename = "cluster")]
    Cluster,

    // Memory
    #[serde(rename = "memory_exhausted")]
    MemoryExhausted { engine: String },

    // Encryption
    #[serde(rename = "encryption")]
    Encryption { cipher: String, detail: String },

    // Engine ops
    #[serde(rename = "array")]
    Array { array: String },

    // Quota
    #[serde(rename = "quota_overcommit")]
    QuotaOvercommit { field: String },
    #[serde(rename = "quota_exceeded")]
    QuotaExceeded { scope: String },
    #[serde(rename = "server_overload")]
    ServerOverload,

    // Clone DDL
    #[serde(rename = "clone_depth_exceeded")]
    CloneDepthExceeded { depth: u32, limit: u32 },
    #[serde(rename = "cannot_clone_mirror")]
    CannotCloneMirror { database: String },
    #[serde(rename = "clone_dependency")]
    CloneDependency { dependents: Vec<String> },
    #[serde(rename = "clone_predates_query_time")]
    ClonePredatesQueryTime { as_of_lsn: u64, created_at_lsn: u64 },
    /// Write refused: the collection's engine has no copy-on-write support,
    /// so a `Shadowed`/`Materializing` clone cannot safely accept writes.
    #[serde(rename = "clone_write_requires_materialize")]
    CloneWriteRequiresMaterialize {
        collection: String,
        engine: String,
        database: String,
    },

    // Backup / Restore
    /// RESTORE targeted `expected` but the envelope belongs to `actual`.
    #[serde(rename = "backup_tenant_mismatch")]
    BackupTenantMismatch { expected: u64, actual: u64 },
    /// The envelope did not decrypt under this server's configured backup KEK.
    #[serde(rename = "backup_key_mismatch")]
    BackupKeyMismatch,

    // Mirror DDL
    /// Write attempted on a mirror database that has not been promoted.
    #[serde(rename = "mirror_read_only")]
    MirrorReadOnly { database: String },
    /// Strong read requested on a mirror; the client should contact the source.
    #[serde(rename = "stale_read_not_leader")]
    StaleReadNotLeader {
        database: String,
        /// Hint: source cluster endpoint the client should redirect to.
        source_cluster: String,
    },
    /// Operation requires the database to be a promoted mirror.
    #[serde(rename = "mirror_not_promoted")]
    MirrorNotPromoted { database: String },
    /// The write committed on the source. A sync mirror did not confirm it in
    /// time, so a client must not retry it as a failed write.
    #[serde(rename = "mirror_sync_timeout")]
    MirrorSyncTimeout { database: String },
    /// `DROP DATABASE` targeted the built-in `default` database.
    #[serde(rename = "cannot_drop_default_database")]
    CannotDropDefaultDatabase,

    // Move Tenant DDL
    #[serde(rename = "move_tenant_drain_timeout")]
    MoveTenantDrainTimeout { tenant: String, source_db: String },
    #[serde(rename = "move_tenant_preflight_failed")]
    MoveTenantPreflightFailed { tenant: String, detail: String },
    #[serde(rename = "move_tenant_snapshot_failed")]
    MoveTenantSnapshotFailed { tenant: String, detail: String },
    #[serde(rename = "move_tenant_cutover_failed")]
    MoveTenantCutoverFailed { tenant: String, detail: String },
    #[serde(rename = "move_tenant_already_at_target")]
    MoveTenantAlreadyAtTarget { tenant: String, target_db: String },

    // Bridge / Dispatch / Internal
    #[serde(rename = "bridge")]
    Bridge {
        plane: String,
        op: String,
        detail: String,
    },
    #[serde(rename = "dispatch")]
    Dispatch { stage: String, detail: String },
    #[serde(rename = "internal")]
    Internal { component: String, detail: String },
}
