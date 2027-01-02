// SPDX-License-Identifier: BUSL-1.1

//! RESP error shape: a simple-error string with a typed prefix.

use super::gateway_map::GatewayErrorMap;
use super::remote_code::remote_code_to_resp_prefix;
use crate::Error;

impl GatewayErrorMap {
    /// Map a gateway error into a RESP simple-error string.
    ///
    /// Follows Redis error format: `ERR <message>` for generic errors, or
    /// a typed prefix (`WRONGTYPE`, `NOTFOUND`, etc.) where applicable.
    pub fn to_resp(err: &Error) -> String {
        match err {
            Error::NotLeader { leader_addr, .. } => {
                format!("MOVED 0 {leader_addr}")
            }
            Error::DeadlineExceeded { .. } => "TIMEOUT query deadline exceeded".into(),
            Error::QueryCancelled { .. } => {
                "CANCELED canceling statement due to user request".into()
            }
            Error::CollectionNotFound { collection, .. } => {
                format!("NOTFOUND collection \"{collection}\" does not exist")
            }
            Error::VectorIndexNotFound { collection, column } => {
                format!("NOTFOUND vector index on '{collection}' ({column}) does not exist")
            }
            Error::RejectedAuthz { .. } => format!("NOPERM {}", err),
            Error::BadRequest { detail }
            | Error::PlanError { detail }
            | Error::PolicyUnenforceable { detail } => format!("ERR {detail}"),
            Error::RejectedConstraint { detail, .. } => format!("CONSTRAINT {detail}"),
            Error::TypeMismatch { detail, .. } => format!("WRONGTYPE {detail}"),
            Error::RetryableSchemaChanged { .. } => format!("ERR {err}"),
            Error::DispatchCapacity { .. } => format!("BUSY {err}"),
            Error::RemoteTyped { code, message } => {
                format!("{} {message}", remote_code_to_resp_prefix(*code))
            }
            // A counter fault answers with the exact reply Redis gives for
            // the same condition.
            Error::DataPlane(crate::bridge::envelope::ErrorCode::CounterFault {
                fault, ..
            }) => {
                format!("ERR {}", fault.message())
            }
            Error::DataPlane(_) => {
                let public = crate::error_classify::classify(err);
                format!(
                    "{} {}",
                    remote_code_to_resp_prefix(public.code()),
                    public.message()
                )
            }
            // Every other variant takes the prefix of its public code, the
            // same prefix a remote rendering of it gets.
            Error::OffsetRegression { .. }
            | Error::ConflictRetry { .. }
            | Error::CalvinSerializationConflict
            | Error::CalvinParticipantError
            | Error::TxnSnapshotTooOld { .. }
            | Error::RejectedPrevalidation { .. }
            | Error::RetryableRefusal { .. }
            | Error::AppendOnlyViolation { .. }
            | Error::BalanceViolation { .. }
            | Error::MaterializedSumTargetNotFound { .. }
            | Error::MaterializedSumResolutionMissing { .. }
            | Error::PeriodLocked { .. }
            | Error::PeriodLockMisconfigured { .. }
            | Error::RetentionViolation { .. }
            | Error::LegalHoldActive { .. }
            | Error::StateTransitionViolation { .. }
            | Error::TransitionCheckViolation { .. }
            | Error::TypeGuardViolation { .. }
            | Error::InsufficientBalance { .. }
            | Error::RateExceeded { .. }
            | Error::DocumentNotFound { .. }
            | Error::CollectionDeactivated { .. }
            | Error::VShardAdmissionCapacityExceeded { .. }
            | Error::CrdtAdmissionRetriesExhausted { .. }
            | Error::CrdtAdmissionInvalidPlan { .. }
            | Error::CrdtAdmissionCallerFence
            | Error::CrdtApplyRequiresAdmission
            | Error::CrdtApplyForbiddenInTransaction
            | Error::NotInTransactionBlock { .. }
            | Error::CrdtAdmissionTimeout { .. }
            | Error::NoLeader { .. }
            | Error::CrossCollectionNotColocated { .. }
            | Error::CloneWriteRequiresMaterialize { .. }
            | Error::BackupTenantMismatch { .. }
            | Error::BackupKeyMismatch
            | Error::QuotaOvercommit { .. }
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
            | Error::Wal(_)
            | Error::Dispatch { .. }
            | Error::Storage { .. }
            | Error::ColdStorage { .. }
            | Error::Serialization { .. }
            | Error::Codec { .. }
            | Error::SegmentCorrupted { .. }
            | Error::MemoryExhausted { .. }
            | Error::Backpressure { .. }
            | Error::Crdt(_)
            | Error::Io(_)
            | Error::Config { .. }
            | Error::Encryption { .. }
            | Error::Bridge { .. }
            | Error::VersionCompat { .. }
            | Error::RestoreTargetNotEmpty { .. }
            | Error::RestoreVerificationFailed { .. }
            | Error::Internal { .. }
            | Error::Shaping(_)
            | Error::Ddl(_)
            | Error::DescriptorVersionAnomaly { .. }
            | Error::CollectionUnstamped { .. }
            | Error::ConstraintScope { .. }
            | Error::CatalogIntegrityViolation { .. }
            | Error::Promql(_)
            | Error::DependentObjectsExist { .. }
            | Error::RoleInUse { .. }
            | Error::CascadeCycle { .. }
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
            | Error::ReadOnlyTransaction { .. }
            | Error::MirrorSyncTimeout { .. }
            | Error::StaleReadNotLeader { .. }
            | Error::WalReadOnly { .. } => format!(
                "{} {err}",
                remote_code_to_resp_prefix(crate::error_classify::classify(err).code())
            ),
        }
    }
}

#[cfg(test)]
#[path = "resp_tests.rs"]
mod tests;
