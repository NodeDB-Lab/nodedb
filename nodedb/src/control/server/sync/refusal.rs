// SPDX-License-Identifier: BUSL-1.1

//! Whether a failed sync dispatch is retryable or terminal.
//!
//! Every engine ack path faces the same question and must answer it the same
//! way: the sender retires its durable entry on a terminal refusal and re-sends
//! on a retryable one, so getting this backwards either loses the write or
//! spins forever re-sending one that will never land.
//!
//! The judgment lives here, in one place, for the same reason the CRDT delta
//! path routes all three of its outcomes through a single function. Deciding
//! terminality per-channel lets two paths disagree about the same error. A
//! shared classifier cannot disagree with itself.

use nodedb_types::sync::wire::AckStatus;

use crate::bridge::envelope::ErrorCode;

/// The reason text when `error` means "nothing applied, re-send the same frame".
///
/// Matched on the typed error only — never by substring-matching the human
/// message, which is how a rewording silently turns a retry into a loss.
pub(super) fn retryable_refusal_reason(error: &crate::Error) -> Option<&str> {
    match error {
        crate::Error::RetryableRefusal { reason } => Some(reason),
        crate::Error::DataPlane(code) => match code {
            ErrorCode::RetryableRefusal { reason } => Some(reason),
            // The fail-stopped core applied nothing: a restart serves the frame.
            ErrorCode::CoreFailStopped { detail, .. } => Some(detail),
            ErrorCode::DeadlineExceeded
            | ErrorCode::QueryCancelled
            | ErrorCode::RejectedConstraint { .. }
            | ErrorCode::RejectedPrevalidation { .. }
            | ErrorCode::SyncRejected { .. }
            | ErrorCode::SyncNotApplied { .. }
            | ErrorCode::NotFound
            | ErrorCode::VectorIndexNotFound { .. }
            | ErrorCode::RejectedAuthz { .. }
            | ErrorCode::ConflictRetry
            | ErrorCode::SerializationConflict { .. }
            | ErrorCode::StalePinnedSchema { .. }
            | ErrorCode::CrdtFrontierMismatch { .. }
            | ErrorCode::ResourcesExhausted
            | ErrorCode::Backpressure { .. }
            | ErrorCode::RejectedDanglingEdge { .. }
            | ErrorCode::DuplicateWrite
            | ErrorCode::AppendOnlyViolation { .. }
            | ErrorCode::BalanceViolation { .. }
            | ErrorCode::PeriodLocked { .. }
            | ErrorCode::PeriodLockMisconfigured { .. }
            | ErrorCode::RetentionViolation { .. }
            | ErrorCode::LegalHoldActive { .. }
            | ErrorCode::StateTransitionViolation { .. }
            | ErrorCode::TransitionCheckViolation { .. }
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
            | ErrorCode::ActiveSqlTransaction { .. }
            | ErrorCode::DependentObjectsExist { .. }
            | ErrorCode::NodeLabelLimit { .. }
            | ErrorCode::ProgramLimitExceeded { .. }
            | ErrorCode::ExecutionLimitExceeded { .. } => None,
        },
        crate::Error::RejectedConstraint { .. }
        | crate::Error::RejectedAuthz { .. }
        | crate::Error::OffsetRegression { .. }
        | crate::Error::DeadlineExceeded { .. }
        | crate::Error::QueryCancelled { .. }
        | crate::Error::ConflictRetry { .. }
        | crate::Error::CalvinSerializationConflict
        | crate::Error::CalvinParticipantError
        | crate::Error::TxnSnapshotTooOld { .. }
        | crate::Error::RejectedPrevalidation { .. }
        | crate::Error::AppendOnlyViolation { .. }
        | crate::Error::BalanceViolation { .. }
        | crate::Error::MaterializedSumTargetNotFound { .. }
        | crate::Error::MaterializedSumResolutionMissing { .. }
        | crate::Error::PeriodLocked { .. }
        | crate::Error::PeriodLockMisconfigured { .. }
        | crate::Error::RetentionViolation { .. }
        | crate::Error::LegalHoldActive { .. }
        | crate::Error::StateTransitionViolation { .. }
        | crate::Error::TransitionCheckViolation { .. }
        | crate::Error::TypeGuardViolation { .. }
        | crate::Error::TypeMismatch { .. }
        | crate::Error::InsufficientBalance { .. }
        | crate::Error::RateExceeded { .. }
        | crate::Error::CollectionNotFound { .. }
        | crate::Error::VectorIndexNotFound { .. }
        | crate::Error::DocumentNotFound { .. }
        | crate::Error::CollectionDeactivated { .. }
        | crate::Error::VShardAdmissionCapacityExceeded { .. }
        | crate::Error::CrdtAdmissionRetriesExhausted { .. }
        | crate::Error::CrdtAdmissionInvalidPlan { .. }
        | crate::Error::CrdtAdmissionCallerFence
        | crate::Error::CrdtApplyRequiresAdmission
        | crate::Error::CrdtApplyForbiddenInTransaction
        | crate::Error::NotInTransactionBlock { .. }
        | crate::Error::CrdtAdmissionTimeout { .. }
        | crate::Error::NoLeader { .. }
        | crate::Error::NotLeader { .. }
        | crate::Error::CrossCollectionNotColocated { .. }
        | crate::Error::CloneWriteRequiresMaterialize { .. }
        | crate::Error::BadRequest { .. }
        | crate::Error::BackupTenantMismatch { .. }
        | crate::Error::BackupKeyMismatch
        | crate::Error::QuotaOvercommit { .. }
        | crate::Error::PlanError { .. }
        | crate::Error::PolicyUnenforceable { .. }
        | crate::Error::FeatureNotSupported { .. }
        | crate::Error::UndefinedFunction { .. }
        | crate::Error::UndefinedObject { .. }
        | crate::Error::ObjectNotInPrerequisiteState { .. }
        | crate::Error::WrongObjectType { .. }
        | crate::Error::UndefinedColumn { .. }
        | crate::Error::TextColumn { .. }
        | crate::Error::AmbiguousColumn { .. }
        | crate::Error::UngroupedColumn { .. }
        | crate::Error::AggregateInClause { .. }
        | crate::Error::InvalidColumnReference { .. }
        | crate::Error::UndefinedOperator { .. }
        | crate::Error::InvalidFromReference { .. }
        | crate::Error::UnknownStrictField { .. }
        | crate::Error::ReservedStrictField { .. }
        | crate::Error::DivisionByZero
        | crate::Error::DataException { .. }
        | crate::Error::MixedSrid { .. }
        | crate::Error::UnknownSrid { .. }
        | crate::Error::NumericValueOutOfRange { .. }
        | crate::Error::InvalidTextRepresentation { .. }
        | crate::Error::DatatypeMismatch { .. }
        | crate::Error::CardinalityViolation { .. }
        | crate::Error::InvalidDatetimeFormat { .. }
        | crate::Error::InvalidArgumentForLogarithm { .. }
        | crate::Error::InvalidArgumentForPowerFunction { .. }
        | crate::Error::DatetimeFieldOverflow { .. }
        | crate::Error::InvalidLimitValue { .. }
        | crate::Error::RetryableSchemaChanged { .. }
        | crate::Error::RetryableLeaderChange { .. }
        | crate::Error::CommittedResultUnavailable { .. }
        | crate::Error::ProposalOutcomeUnknown { .. }
        | crate::Error::GroupQuorumUnavailable { .. }
        | crate::Error::GroupMarksUnavailable { .. }
        | crate::Error::BackupCaptureMoved { .. }
        | crate::Error::MetadataLeaderUnavailable
        | crate::Error::MetadataGroupGone { .. }
        | crate::Error::MetadataDdlSuperseded { .. }
        | crate::Error::AuthorizationStateBehind { .. }
        | crate::Error::LinearizableReadRefused { .. }
        | crate::Error::ExecutionLimitExceeded { .. }
        | crate::Error::LimitExceeded { .. }
        | crate::Error::Wal(_)
        | crate::Error::Dispatch { .. }
        | crate::Error::DispatchCapacity { .. }
        | crate::Error::Storage { .. }
        | crate::Error::ColdStorage { .. }
        | crate::Error::Serialization { .. }
        | crate::Error::Codec { .. }
        | crate::Error::SegmentCorrupted { .. }
        | crate::Error::MemoryExhausted { .. }
        | crate::Error::Backpressure { .. }
        | crate::Error::Crdt(_)
        | crate::Error::Io(_)
        | crate::Error::Config { .. }
        | crate::Error::Encryption { .. }
        | crate::Error::Bridge { .. }
        | crate::Error::VersionCompat { .. }
        | crate::Error::RestoreTargetNotEmpty { .. }
        | crate::Error::RestoreVerificationFailed { .. }
        | crate::Error::Internal { .. }
        | crate::Error::Shaping(_)
        | crate::Error::RemoteTyped { .. }
        | crate::Error::Ddl(_)
        | crate::Error::DescriptorVersionAnomaly { .. }
        | crate::Error::CollectionUnstamped { .. }
        | crate::Error::ConstraintScope { .. }
        | crate::Error::CatalogIntegrityViolation { .. }
        | crate::Error::Promql(_)
        | crate::Error::DependentObjectsExist { .. }
        | crate::Error::RoleInUse { .. }
        | crate::Error::CascadeCycle { .. }
        | crate::Error::CrossShardInExplicitTransaction
        | crate::Error::SequencerUnavailable
        | crate::Error::SessionCapExceeded { .. }
        | crate::Error::UserConnectionCapExceeded { .. }
        | crate::Error::SessionIdleTimeout
        | crate::Error::SessionTokenExpired
        | crate::Error::SessionTokenRevoked
        | crate::Error::SessionKilledByAdmin
        | crate::Error::SessionUserDropped
        | crate::Error::OidcProviderTenantUnavailable { .. }
        | crate::Error::ExternalRoleUndefined { .. }
        | crate::Error::OidcNoDefaultDatabase { .. }
        | crate::Error::TenantVectorDimExceeded { .. }
        | crate::Error::TenantGraphDepthExceeded { .. }
        | crate::Error::StorageQuotaExceeded { .. }
        | crate::Error::RoleInheritanceCycle { .. }
        | crate::Error::RoleInheritanceDepthExceeded { .. }
        | crate::Error::OllpExhausted { .. }
        | crate::Error::MirrorReadOnly { .. }
        | crate::Error::ReadOnlyTransaction { .. }
        | crate::Error::MirrorSyncTimeout { .. }
        | crate::Error::StaleReadNotLeader { .. }
        | crate::Error::WalReadOnly { .. } => None,
    }
}

/// Whether `error` means the write never got a verdict, as opposed to being
/// refused on its merits.
///
/// These are the failures where the cluster never judged the write at all — it
/// timed out, the leader moved, a quorum or the sequencer was absent, memory or
/// rate pressure shed it, the dispatcher refused it at capacity, or a
/// concurrent change aborted it before it applied. Nothing about the write
/// itself is wrong, so the same bytes are expected to land once the condition
/// clears.
fn is_indeterminate(error: &crate::Error) -> bool {
    match error {
        crate::Error::DeadlineExceeded { .. }
        | crate::Error::QueryCancelled { .. }
        | crate::Error::CrdtAdmissionTimeout { .. }
        | crate::Error::NoLeader { .. }
        | crate::Error::NotLeader { .. }
        | crate::Error::StaleReadNotLeader { .. }
        | crate::Error::SequencerUnavailable
        | crate::Error::Backpressure { .. }
        | crate::Error::DispatchCapacity { .. }
        | crate::Error::ConflictRetry { .. }
        | crate::Error::RetryableRefusal { .. }
        // A concurrent change aborted the write before it applied: the
        // retryable class `40`.
        | crate::Error::RetryableSchemaChanged { .. }
        | crate::Error::CrdtAdmissionRetriesExhausted { .. }
        | crate::Error::CalvinSerializationConflict
        | crate::Error::CalvinParticipantError
        | crate::Error::TxnSnapshotTooOld { .. }
        // No leader or no quorum took the write: the retryable leader class.
        | crate::Error::RetryableLeaderChange { .. }
        | crate::Error::GroupQuorumUnavailable { .. }
        | crate::Error::GroupMarksUnavailable { .. }
        | crate::Error::BackupCaptureMoved { .. }
        | crate::Error::MetadataLeaderUnavailable
        | crate::Error::MetadataDdlSuperseded { .. }
        | crate::Error::AuthorizationStateBehind { .. }
        | crate::Error::LinearizableReadRefused { .. }
        // Shed by a resource or rate gate: the class `53`.
        | crate::Error::VShardAdmissionCapacityExceeded { .. }
        | crate::Error::MemoryExhausted { .. }
        | crate::Error::RateExceeded { .. }
        | crate::Error::WalReadOnly { .. } => true,
        crate::Error::DataPlane(code) => is_indeterminate_code(code),
        crate::Error::OllpExhausted { cause, .. } => match cause {
            crate::OllpExhaustedCause::PredicateDrift
            | crate::OllpExhaustedCause::AdmissionRefused { .. } => true,
            crate::OllpExhaustedCause::PreAdmission(inner) => is_indeterminate(inner),
        },
        // The write committed: pushing the same bytes again applies it twice.
        crate::Error::CommittedResultUnavailable { .. }
        | crate::Error::ProposalOutcomeUnknown { .. }
        | crate::Error::MetadataGroupGone { .. } => false,
        // Refused on its merits, or a fault the same bytes reproduce.
        crate::Error::RejectedConstraint { .. }
        | crate::Error::RejectedAuthz { .. }
        | crate::Error::OffsetRegression { .. }
        | crate::Error::RejectedPrevalidation { .. }
        | crate::Error::AppendOnlyViolation { .. }
        | crate::Error::BalanceViolation { .. }
        | crate::Error::MaterializedSumTargetNotFound { .. }
        | crate::Error::MaterializedSumResolutionMissing { .. }
        | crate::Error::PeriodLocked { .. }
        | crate::Error::PeriodLockMisconfigured { .. }
        | crate::Error::RetentionViolation { .. }
        | crate::Error::LegalHoldActive { .. }
        | crate::Error::StateTransitionViolation { .. }
        | crate::Error::TransitionCheckViolation { .. }
        | crate::Error::TypeGuardViolation { .. }
        | crate::Error::TypeMismatch { .. }
        | crate::Error::InsufficientBalance { .. }
        | crate::Error::CollectionNotFound { .. }
        | crate::Error::VectorIndexNotFound { .. }
        | crate::Error::DocumentNotFound { .. }
        | crate::Error::CollectionDeactivated { .. }
        | crate::Error::CrdtAdmissionInvalidPlan { .. }
        | crate::Error::CrdtAdmissionCallerFence
        | crate::Error::CrdtApplyRequiresAdmission
        | crate::Error::CrdtApplyForbiddenInTransaction
        | crate::Error::NotInTransactionBlock { .. }
        | crate::Error::CrossCollectionNotColocated { .. }
        | crate::Error::CloneWriteRequiresMaterialize { .. }
        | crate::Error::BadRequest { .. }
        | crate::Error::BackupTenantMismatch { .. }
        | crate::Error::BackupKeyMismatch
        | crate::Error::QuotaOvercommit { .. }
        | crate::Error::PlanError { .. }
        | crate::Error::PolicyUnenforceable { .. }
        | crate::Error::FeatureNotSupported { .. }
        | crate::Error::UndefinedFunction { .. }
        | crate::Error::UndefinedObject { .. }
        | crate::Error::ObjectNotInPrerequisiteState { .. }
        | crate::Error::WrongObjectType { .. }
        | crate::Error::UndefinedColumn { .. }
        | crate::Error::TextColumn { .. }
        | crate::Error::AmbiguousColumn { .. }
        | crate::Error::UngroupedColumn { .. }
        | crate::Error::AggregateInClause { .. }
        | crate::Error::InvalidColumnReference { .. }
        | crate::Error::UndefinedOperator { .. }
        | crate::Error::InvalidFromReference { .. }
        | crate::Error::UnknownStrictField { .. }
        | crate::Error::ReservedStrictField { .. }
        | crate::Error::DivisionByZero
        | crate::Error::DataException { .. }
        | crate::Error::MixedSrid { .. }
        | crate::Error::UnknownSrid { .. }
        | crate::Error::NumericValueOutOfRange { .. }
        | crate::Error::InvalidTextRepresentation { .. }
        | crate::Error::DatatypeMismatch { .. }
        | crate::Error::CardinalityViolation { .. }
        | crate::Error::InvalidDatetimeFormat { .. }
        | crate::Error::InvalidArgumentForLogarithm { .. }
        | crate::Error::InvalidArgumentForPowerFunction { .. }
        | crate::Error::DatetimeFieldOverflow { .. }
        | crate::Error::InvalidLimitValue { .. }
        | crate::Error::ExecutionLimitExceeded { .. }
        | crate::Error::LimitExceeded { .. }
        | crate::Error::Wal(_)
        | crate::Error::Dispatch { .. }
        | crate::Error::Storage { .. }
        | crate::Error::ColdStorage { .. }
        | crate::Error::Serialization { .. }
        | crate::Error::Codec { .. }
        | crate::Error::SegmentCorrupted { .. }
        | crate::Error::Crdt(_)
        | crate::Error::Io(_)
        | crate::Error::Config { .. }
        | crate::Error::Encryption { .. }
        | crate::Error::Bridge { .. }
        | crate::Error::VersionCompat { .. }
        | crate::Error::RestoreTargetNotEmpty { .. }
        | crate::Error::RestoreVerificationFailed { .. }
        | crate::Error::Internal { .. }
        | crate::Error::Shaping(_)
        | crate::Error::RemoteTyped { .. }
        | crate::Error::Ddl(_)
        | crate::Error::DescriptorVersionAnomaly { .. }
        | crate::Error::CollectionUnstamped { .. }
        | crate::Error::ConstraintScope { .. }
        | crate::Error::CatalogIntegrityViolation { .. }
        | crate::Error::Promql(_)
        | crate::Error::DependentObjectsExist { .. }
        | crate::Error::RoleInUse { .. }
        | crate::Error::CascadeCycle { .. }
        | crate::Error::CrossShardInExplicitTransaction
        | crate::Error::SessionCapExceeded { .. }
        | crate::Error::UserConnectionCapExceeded { .. }
        | crate::Error::SessionIdleTimeout
        | crate::Error::SessionTokenExpired
        | crate::Error::SessionTokenRevoked
        | crate::Error::SessionKilledByAdmin
        | crate::Error::SessionUserDropped
        | crate::Error::OidcProviderTenantUnavailable { .. }
        | crate::Error::ExternalRoleUndefined { .. }
        | crate::Error::OidcNoDefaultDatabase { .. }
        | crate::Error::TenantVectorDimExceeded { .. }
        | crate::Error::TenantGraphDepthExceeded { .. }
        | crate::Error::StorageQuotaExceeded { .. }
        | crate::Error::RoleInheritanceCycle { .. }
        | crate::Error::RoleInheritanceDepthExceeded { .. }
        | crate::Error::MirrorReadOnly { .. }
        | crate::Error::ReadOnlyTransaction { .. }
        | crate::Error::MirrorSyncTimeout { .. } => false,
    }
}

/// [`is_indeterminate`] for a Data-Plane verdict.
fn is_indeterminate_code(code: &ErrorCode) -> bool {
    match code {
        ErrorCode::DeadlineExceeded
        | ErrorCode::QueryCancelled
        | ErrorCode::ExpiredBeforeExecution
        | ErrorCode::ResourcesExhausted
        | ErrorCode::Backpressure { .. }
        | ErrorCode::DispatchCapacity { .. }
        | ErrorCode::ConflictRetry
        | ErrorCode::SerializationConflict { .. }
        | ErrorCode::RetryableRefusal { .. }
        | ErrorCode::CoreFailStopped { .. }
        | ErrorCode::OllpRetryRequired
        | ErrorCode::CrdtFrontierMismatch { .. }
        | ErrorCode::CollectionDraining { .. }
        | ErrorCode::RateExceeded { .. }
        | ErrorCode::TransactionRollback { .. } => true,
        // A sync hold is decided by the session that owns the stream before
        // it reaches this classifier. Every other code is a verdict. A
        // stale-pin refusal is final on every replica: nothing applied.
        ErrorCode::RejectedConstraint { .. }
        | ErrorCode::RejectedPrevalidation { .. }
        | ErrorCode::StalePinnedSchema { .. }
        | ErrorCode::SyncRejected { .. }
        | ErrorCode::SyncNotApplied { .. }
        | ErrorCode::NotFound
        | ErrorCode::VectorIndexNotFound { .. }
        | ErrorCode::RejectedAuthz { .. }
        | ErrorCode::RejectedDanglingEdge { .. }
        | ErrorCode::DuplicateWrite
        | ErrorCode::AppendOnlyViolation { .. }
        | ErrorCode::BalanceViolation { .. }
        | ErrorCode::PeriodLocked { .. }
        | ErrorCode::PeriodLockMisconfigured { .. }
        | ErrorCode::RetentionViolation { .. }
        | ErrorCode::LegalHoldActive { .. }
        | ErrorCode::StateTransitionViolation { .. }
        | ErrorCode::TransitionCheckViolation { .. }
        | ErrorCode::TypeGuardViolation { .. }
        | ErrorCode::TypeMismatch { .. }
        | ErrorCode::CounterFault { .. }
        | ErrorCode::InsufficientBalance { .. }
        | ErrorCode::RecursionDepthExceeded { .. }
        | ErrorCode::UndefinedColumn { .. }
        | ErrorCode::TextColumn { .. }
        | ErrorCode::Internal { .. }
        | ErrorCode::Unsupported { .. }
        | ErrorCode::RollbackFailed { .. }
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
        | ErrorCode::BadRequest { .. }
        | ErrorCode::ActiveSqlTransaction { .. }
        | ErrorCode::DependentObjectsExist { .. }
        | ErrorCode::NodeLabelLimit { .. }
        | ErrorCode::ProgramLimitExceeded { .. }
        | ErrorCode::ExecutionLimitExceeded { .. } => false,
    }
}

/// Whether the same frame is expected to land once `error`'s condition
/// clears. Every sync path that reports a failed dispatch asks this.
pub(crate) fn is_retryable_dispatch_error(error: &crate::Error) -> bool {
    retryable_refusal_reason(error).is_some() || is_indeterminate(error)
}

/// Whether `error` leaves the commit of a proposal unknown. An idempotent
/// write can re-send after it, since a committed first send makes the re-send
/// a no-op.
pub(crate) fn is_unknown_commit_outcome(error: &crate::Error) -> bool {
    matches!(
        error,
        crate::Error::ProposalOutcomeUnknown { .. }
            | crate::Error::CommittedResultUnavailable { .. }
    )
}

/// The [`AckStatus`] an engine ack must carry when its dispatch failed.
///
/// A dispatch can fail because the write was refused on its merits (terminal —
/// the sender must compensate) or because it never got a verdict at all: a
/// timeout, a moved leader, shed load. The second kind is retryable, and
/// reporting it as [`AckStatus::Rejected`] tells the sender to permanently drop
/// a write the cluster never actually refused — a silent loss on every
/// transient failure, which are precisely the failures that do occur in normal
/// operation.
///
/// `next_seq` is the sequence the sender resumes from — its own seq for
/// this batch, since nothing applied.
pub(super) fn ack_status_for_dispatch_error(error: &crate::Error, next_seq: u64) -> AckStatus {
    if is_retryable_dispatch_error(error) {
        return AckStatus::Gap { expected: next_seq };
    }
    AckStatus::Rejected {
        reason: error.to_string(),
    }
}

#[cfg(test)]
#[path = "refusal_tests.rs"]
mod tests;
