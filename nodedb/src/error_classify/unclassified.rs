// SPDX-License-Identifier: BUSL-1.1

//! Which internal errors carry no classification a caller acts on.

use crate::error::Error;

/// True when the error carries neither a client-matchable classification from
/// [`super::classify`] nor a retry contract a caller matches by variant. Only these
/// may be re-wrapped in a transport error.
pub(crate) fn is_unclassified_failure(e: &Error) -> bool {
    match e {
        Error::Wal(_)
        | Error::Dispatch { .. }
        | Error::Storage { .. }
        | Error::ColdStorage { .. }
        | Error::Serialization { .. }
        | Error::Codec { .. }
        | Error::SegmentCorrupted { .. }
        | Error::Io(_)
        | Error::Config { .. }
        | Error::Encryption { .. }
        | Error::Bridge { .. }
        | Error::VersionCompat { .. }
        | Error::RestoreTargetNotEmpty { .. }
        | Error::RestoreVerificationFailed { .. }
        | Error::Internal { .. }
        | Error::DescriptorVersionAnomaly { .. }
        | Error::CatalogIntegrityViolation { .. }
        | Error::CollectionUnstamped { .. }
        | Error::ConstraintScope { .. }
        | Error::MaterializedSumResolutionMissing { .. }
        | Error::CascadeCycle { .. } => true,
        // A CRDT error is classified unless its Data-Plane verdict is a
        // server fault.
        Error::Crdt(crdt) => matches!(
            crate::bridge::envelope::ErrorCode::from(crdt),
            crate::bridge::envelope::ErrorCode::Internal { .. }
        ),
        // A client-matchable class or a retry contract a caller matches by
        // variant.
        Error::RejectedConstraint { .. }
        | Error::RejectedAuthz { .. }
        | Error::OffsetRegression { .. }
        | Error::DeadlineExceeded { .. }
        | Error::QueryCancelled { .. }
        | Error::ConflictRetry { .. }
        | Error::CalvinSerializationConflict
        | Error::CalvinParticipantError
        | Error::TxnSnapshotTooOld { .. }
        | Error::RejectedPrevalidation { .. }
        | Error::RetryableRefusal { .. }
        | Error::AppendOnlyViolation { .. }
        | Error::BalanceViolation { .. }
        | Error::MaterializedSumTargetNotFound { .. }
        | Error::PeriodLocked { .. }
        | Error::PeriodLockMisconfigured { .. }
        | Error::RetentionViolation { .. }
        | Error::LegalHoldActive { .. }
        | Error::StateTransitionViolation { .. }
        | Error::TransitionCheckViolation { .. }
        | Error::TypeGuardViolation { .. }
        | Error::TypeMismatch { .. }
        | Error::InsufficientBalance { .. }
        | Error::RateExceeded { .. }
        | Error::CollectionNotFound { .. }
        | Error::VectorIndexNotFound { .. }
        | Error::DocumentNotFound { .. }
        | Error::CollectionDeactivated { .. }
        | Error::VShardAdmissionCapacityExceeded { .. }
        | Error::CrdtAdmissionRetriesExhausted { .. }
        | Error::CrdtAdmissionInvalidPlan { .. }
        | Error::CrdtAdmissionCallerFence
        | Error::CrdtApplyRequiresAdmission
        | Error::CrdtApplyForbiddenInTransaction
        | Error::NotInTransactionBlock { .. }
        | Error::ReadOnlyTransaction { .. }
        | Error::CrdtAdmissionTimeout { .. }
        | Error::NoLeader { .. }
        | Error::NotLeader { .. }
        | Error::CrossCollectionNotColocated { .. }
        | Error::CloneWriteRequiresMaterialize { .. }
        | Error::BadRequest { .. }
        | Error::BackupTenantMismatch { .. }
        | Error::BackupKeyMismatch
        | Error::QuotaOvercommit { .. }
        | Error::PlanError { .. }
        | Error::PolicyUnenforceable { .. }
        | Error::FeatureNotSupported { .. }
        | Error::UndefinedFunction { .. }
        | Error::UndefinedObject { .. }
        | Error::ObjectNotInPrerequisiteState { .. }
        | Error::WrongObjectType { .. }
        | Error::UndefinedColumn { .. }
        | Error::TextColumn { .. }
        | Error::AmbiguousColumn { .. }
        | Error::UngroupedColumn { .. }
        | Error::AggregateInClause { .. }
        | Error::InvalidColumnReference { .. }
        | Error::UndefinedOperator { .. }
        | Error::InvalidFromReference { .. }
        | Error::UnknownStrictField { .. }
        | Error::ReservedStrictField { .. }
        | Error::DivisionByZero
        | Error::DataException { .. }
        | Error::MixedSrid { .. }
        | Error::UnknownSrid { .. }
        | Error::NumericValueOutOfRange { .. }
        | Error::InvalidTextRepresentation { .. }
        | Error::DatatypeMismatch { .. }
        | Error::CardinalityViolation { .. }
        | Error::InvalidDatetimeFormat { .. }
        | Error::InvalidArgumentForLogarithm { .. }
        | Error::InvalidArgumentForPowerFunction { .. }
        | Error::DatetimeFieldOverflow { .. }
        | Error::InvalidLimitValue { .. }
        | Error::RetryableSchemaChanged { .. }
        | Error::RetryableLeaderChange { .. }
        | Error::CommittedResultUnavailable { .. }
        | Error::ProposalOutcomeUnknown { .. }
        | Error::GroupQuorumUnavailable { .. }
        | Error::GroupMarksUnavailable { .. }
        | Error::BackupCaptureMoved { .. }
        | Error::MetadataLeaderUnavailable
        | Error::MetadataGroupGone { .. }
        | Error::MetadataDdlSuperseded { .. }
        | Error::AuthorizationStateBehind { .. }
        | Error::LinearizableReadRefused { .. }
        | Error::ExecutionLimitExceeded { .. }
        | Error::LimitExceeded { .. }
        | Error::DispatchCapacity { .. }
        | Error::MemoryExhausted { .. }
        | Error::Backpressure { .. }
        | Error::Shaping(_)
        | Error::Ddl(_)
        | Error::RemoteTyped { .. }
        | Error::DataPlane(_)
        | Error::Promql(_)
        | Error::DependentObjectsExist { .. }
        | Error::RoleInUse { .. }
        | Error::CrossShardInExplicitTransaction
        | Error::SequencerUnavailable
        | Error::SessionCapExceeded { .. }
        | Error::UserConnectionCapExceeded { .. }
        | Error::SessionIdleTimeout
        | Error::SessionTokenExpired
        | Error::SessionTokenRevoked
        | Error::SessionKilledByAdmin
        | Error::SessionUserDropped
        | Error::OidcProviderTenantUnavailable { .. }
        | Error::ExternalRoleUndefined { .. }
        | Error::OidcNoDefaultDatabase { .. }
        | Error::TenantVectorDimExceeded { .. }
        | Error::TenantGraphDepthExceeded { .. }
        | Error::StorageQuotaExceeded { .. }
        | Error::RoleInheritanceCycle { .. }
        | Error::RoleInheritanceDepthExceeded { .. }
        | Error::OllpExhausted { .. }
        | Error::MirrorReadOnly { .. }
        | Error::MirrorSyncTimeout { .. }
        | Error::StaleReadNotLeader { .. }
        | Error::WalReadOnly { .. } => false,
    }
}

#[cfg(test)]
#[path = "unclassified_tests.rs"]
mod tests;
