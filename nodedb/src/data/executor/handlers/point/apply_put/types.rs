// SPDX-License-Identifier: BUSL-1.1

//! Parameter and outcome types for [`CoreLoop::apply_point_put`], plus the
//! enforcement-error mapping shared with the delete path.

use nodedb_types::Surrogate;

use crate::bridge::envelope::ErrorCode;
use crate::data::executor::handlers::transaction::undo::UndoEntry;
use crate::engine::document::store::StorageKey;
use nodedb_physical::physical_plan::ResolvedSumTarget;

/// Consumed input for point-put preparation and the combined apply wrapper.
pub(in crate::data::executor) struct PointPutParams<'a> {
    pub database_id: u64,
    pub tid: u64,
    pub collection: &'a str,
    pub storage_key: StorageKey,
    pub surrogate: Surrogate,
    pub value: &'a [u8],
    /// Whether to index the document's text into the inverted BM25 index.
    ///
    /// `true` for native writes (PointPut/Insert/Upsert/batch/insert-select),
    /// which own the full write. `false` for CRDT-sync materialization: that
    /// path receives text via a separate `FtsIndexDoc` sync frame, so indexing
    /// here too would double-index the same surrogate.
    pub index_text: bool,
    /// Roles held by the authenticated user, consumed by role-gated state
    /// transition constraints. Empty for internal/system callers.
    pub user_roles: &'a [String],
    /// Whether to run stateless PUT enforcement (append-only, period lock,
    /// state transitions, transition-check predicates).
    ///
    /// `true` for user-DML callers (PointPut/Insert/Upsert/batch/
    /// insert-select), which must be admission-checked. `false` for
    /// CRDT-sync materialization: those deltas already passed admission on
    /// their origin replica (CRDT constraint validation happens at the Raft
    /// commit phase), so re-running enforcement here would double-check
    /// already-accepted writes.
    pub enforce: bool,
    /// Who judges this row's UNIQUE claims. `Row` probes the committed index
    /// here, which is correct only for a unit of one row. A caller writing
    /// several rows as one unit judges the unit's post-state first and passes
    /// `Unit`: a per-row probe refuses a value a later row of the unit
    /// releases.
    pub unique: crate::data::executor::enforcement::unique::UniqueJudge,
    /// WAL LSN the Control Plane allocated for this write (`None` for writes
    /// with no threaded LSN — e.g. some internal/materialization paths). Used
    /// to advance the checkpoint watermark of any secondary vector index this
    /// document feeds, so startup WAL replay can skip a straddling-segment
    /// record the vector checkpoint already absorbed. On the replay paths this
    /// carries the record's own LSN.
    pub wal_lsn: Option<crate::types::Lsn>,
    /// `(target collection, join-key value)` → target row surrogate, resolved
    /// on the Control Plane at plan time — read by period-lock enforcement to
    /// find its reference row. Empty for a caller whose statement type
    /// resolves nothing, or for `enforce: false` callers, which never read it.
    pub resolved_targets: &'a [ResolvedSumTarget],
    /// Which fields this write puts in scope for typeguard validation.
    ///
    /// `Document` for an insert-shaped write, `Assigned` for a merge-shaped
    /// one (the UPSERT and MERGE update arms), and `InjectOnly` for redo
    /// replay and derived writes, which a commit already judged.
    pub guards: crate::data::executor::enforcement::typeguard::GuardScope<'a>,
    /// The valid-time change this write makes to the row's current version.
    /// An insert replaces both bounds. A write that names no valid time
    /// passes the default and keeps the current version's interval. A
    /// stamp in `apply_scope.bitemporal_stamps` overrides it.
    pub valid_time: nodedb_physical::physical_plan::ValidTimeChange,
}

/// Row identity and durable ordering for an exact installed image.
pub(in crate::data::executor) struct InstalledDocumentRow<'a> {
    pub database_id: u64,
    pub tid: u64,
    pub collection: &'a str,
    pub storage_key: StorageKey,
    pub surrogate: Surrogate,
    pub wal_lsn: Option<crate::types::Lsn>,
}

/// A head decision published only after its transaction commits.
#[derive(Debug, Clone)]
pub(in crate::data::executor) struct InstalledHeadReceipt {
    pub collection: String,
    pub prior: Option<crate::types::hash_chain::ChainHead>,
    pub installed: crate::types::hash_chain::ChainHead,
    pub changed: bool,
}

/// Capture of the mutations an [`CoreLoop::apply_point_put`](crate::data::executor::core_loop::CoreLoop::apply_point_put)
/// performed, so a transactional caller can build an undo entry that fully
/// reverses it.
pub(in crate::data::executor) struct PointPutOutcome {
    /// Prior stored bytes when this put replaced an existing row, else `None`.
    pub prior_value: Option<Vec<u8>>,
    /// Exact canonical and stored forms, layout witness, and selected version.
    pub installed: crate::types::SharedInstalledDocument,
    /// `(field, value)` pairs whose index entries this op wrote at
    /// `installed.version.sys_from`: a live entry for every value the row gained, a
    /// tombstone for every value it dropped. A transactional caller removes
    /// them on rollback. Autocommit callers ignore it.
    pub index_tuples: Vec<(String, String)>,
    /// Undo entries for every in-memory mutation this put made, in the order
    /// it made them: R-tree and `spatial_doc_map` entries, vector nodes and
    /// indexes, and sparse-vector postings. A dropped redb transaction does not reverse
    /// them. A transactional caller pushes them onto its undo log. An
    /// autocommit caller that abandons the write reverses them with
    /// `undo_memory_effects`.
    pub memory_undo: Vec<UndoEntry>,
    /// Pre-images of the column-stats read-modify-write this put performed, so a
    /// transactional caller can push `UndoEntry::StatsRestore` reversals. Each
    /// element is `(stats_key, prior_bytes)`: `prior_bytes = Some(b)` restores
    /// the exact `ColumnStats` that existed before, `None` removes a key the op
    /// created. Autocommit callers ignore it.
    pub stats_prior: Vec<crate::engine::sparse::stats::StatsPreImage>,
    /// `Some` when the put installed a version below the row's newest
    /// version: the index entries it wrote at its successor's ordinal. Such
    /// a put ran no current-state side effect.
    pub history:
        Option<crate::data::executor::handlers::point::history_install::SuccessorIndexWrites>,
}

/// Map an enforcement check's `ErrorCode` onto the crate's typed `Error`.
///
/// The enforcement modules under `enforcement/` are shared with the
/// transactional path (`tx_point_put`), which surfaces `ErrorCode` directly.
/// `apply_point_put` runs inside `crate::Result`, so violations are
/// translated here to the equivalent `crate::Error` variant.
pub(in crate::data::executor) fn map_enforcement_error(e: ErrorCode) -> crate::Error {
    match e {
        ErrorCode::AppendOnlyViolation { collection } => crate::Error::AppendOnlyViolation {
            collection,
            detail: "append-only collection: UPDATE rejected".to_string(),
        },
        ErrorCode::PeriodLocked { collection } => crate::Error::PeriodLocked {
            collection,
            detail: "period is closed or locked".to_string(),
        },
        ErrorCode::PeriodLockMisconfigured {
            collection,
            ref_table,
            status_column,
            row_identity,
        } => crate::Error::PeriodLockMisconfigured {
            collection,
            ref_table,
            status_column,
            row_identity,
        },
        ErrorCode::StateTransitionViolation { collection, detail } => {
            crate::Error::StateTransitionViolation { collection, detail }
        }
        ErrorCode::VectorIndexNotFound { collection, column } => {
            crate::Error::VectorIndexNotFound { collection, column }
        }
        ErrorCode::TransitionCheckViolation { collection, detail } => {
            crate::Error::TransitionCheckViolation { collection, detail }
        }
        ErrorCode::RetentionViolation { collection } => crate::Error::RetentionViolation {
            collection,
            detail: "row is younger than the configured retention period".to_string(),
        },
        ErrorCode::LegalHoldActive { collection } => crate::Error::LegalHoldActive {
            collection,
            detail: "collection has an active legal hold: DELETE rejected".to_string(),
        },
        // Every other verdict keeps its code, so the statement renders the
        // SQLSTATE the transactional path renders for it.
        other @ (ErrorCode::DeadlineExceeded
        | ErrorCode::RejectedConstraint { .. }
        | ErrorCode::RejectedPrevalidation { .. }
        | ErrorCode::RetryableRefusal { .. }
        | ErrorCode::CoreFailStopped { .. }
        | ErrorCode::SyncRejected { .. }
        | ErrorCode::SyncNotApplied { .. }
        | ErrorCode::NotFound
        | ErrorCode::RejectedAuthz { .. }
        | ErrorCode::ConflictRetry
        | ErrorCode::CrdtFrontierMismatch { .. }
        | ErrorCode::ResourcesExhausted
        | ErrorCode::Backpressure { .. }
        | ErrorCode::RejectedDanglingEdge { .. }
        | ErrorCode::DuplicateWrite
        | ErrorCode::BalanceViolation { .. }
        | ErrorCode::TypeGuardViolation { .. }
        | ErrorCode::TypeMismatch { .. }
        | ErrorCode::CounterFault { .. }
        | ErrorCode::InsufficientBalance { .. }
        | ErrorCode::RateExceeded { .. }
        | ErrorCode::CollectionDraining { .. }
        | ErrorCode::RecursionDepthExceeded { .. }
        | ErrorCode::UndefinedColumn { .. }
        | ErrorCode::TextColumn { .. }
        | ErrorCode::Internal { .. }
        | ErrorCode::Unsupported { .. }
        | ErrorCode::RollbackFailed { .. }
        | ErrorCode::OllpRetryRequired
        | ErrorCode::DivisionByZero
        | ErrorCode::UndefinedFunction { .. }
        | ErrorCode::DataException { .. }
        | ErrorCode::NumericValueOutOfRange { .. }
        | ErrorCode::InvalidTextRepresentation { .. }
        | ErrorCode::DatatypeMismatch { .. }
        | ErrorCode::CardinalityViolation { .. }
        | ErrorCode::InvalidDatetimeFormat { .. }
        | ErrorCode::InvalidArgumentForLogarithm { .. }
        | ErrorCode::InvalidArgumentForPowerFunction { .. }
        | ErrorCode::DatetimeFieldOverflow { .. }
        | ErrorCode::UndefinedObject { .. }
        | ErrorCode::ObjectNotInPrerequisiteState { .. }
        | ErrorCode::DispatchCapacity { .. }
        | ErrorCode::ExpiredBeforeExecution
        | ErrorCode::BadRequest { .. }
        | ErrorCode::TransactionRollback { .. }
        | ErrorCode::SerializationConflict { .. }
        | ErrorCode::StalePinnedSchema { .. }
        | ErrorCode::ActiveSqlTransaction { .. }
        | ErrorCode::DependentObjectsExist { .. }
        | ErrorCode::NodeLabelLimit { .. }
        | ErrorCode::ProgramLimitExceeded { .. }
        | ErrorCode::ExecutionLimitExceeded { .. }) => crate::Error::DataPlane(other),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A verdict with no Control-Plane twin keeps its code instead of
    /// becoming a storage error.
    #[test]
    fn an_unmapped_verdict_keeps_its_code() {
        let code = ErrorCode::TypeGuardViolation {
            collection: "orders".into(),
            detail: "amount must be positive".into(),
        };
        match map_enforcement_error(code.clone()) {
            crate::Error::DataPlane(kept) => assert_eq!(kept, code),
            other => panic!("expected the typed verdict, got {other:?}"),
        }
    }
}
