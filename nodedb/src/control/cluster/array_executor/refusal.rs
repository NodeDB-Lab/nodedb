// SPDX-License-Identifier: BUSL-1.1

//! The cluster error an array shard answers with when its Data Plane refuses.
//!
//! A coded refusal crosses as `ClusterError::DataPlane`, so the coordinator
//! rebuilds `crate::Error::DataPlane(code)` and renders the SQLSTATE a
//! single-node execution renders. Only a refusal with no code is a storage
//! error. A local-execution error crosses in its typed wire form and keeps
//! its class.

use nodedb_cluster::error::ClusterError;
use nodedb_cluster::rpc_codec::DataPlaneErrorCode;

use crate::bridge::envelope::Response;

/// The cluster error for a Data-Plane response with an error status.
pub(super) fn refusal_error(context: &str, response: &Response) -> ClusterError {
    match response.error_code.as_deref() {
        Some(code) => ClusterError::DataPlane {
            code: code.clone().into(),
        },
        None => ClusterError::Storage {
            detail: format!("{context}: data plane returned an error status with no error code"),
        },
    }
}

/// The cluster error for a local-execution error.
///
/// - A Data-Plane verdict keeps its code.
/// - A deadline and a capacity refusal cross as their Data-Plane verdicts.
/// - A missing leader crosses as `WrongOwner`, so the coordinator re-reads
///   its routing and retries.
/// - Every other error crosses as `ShardExecution` with its typed wire form.
///   `context` goes before its message in the log detail.
pub(super) fn execution_error(context: &str, error: crate::Error) -> ClusterError {
    match error {
        crate::Error::DataPlane(code) => ClusterError::DataPlane { code: code.into() },
        crate::Error::DeadlineExceeded { .. } => ClusterError::DataPlane {
            code: DataPlaneErrorCode::DeadlineExceeded,
        },
        crate::Error::QueryCancelled { .. } => ClusterError::DataPlane {
            code: DataPlaneErrorCode::QueryCancelled,
        },
        capacity @ crate::Error::DispatchCapacity { .. } => ClusterError::DataPlane {
            code: DataPlaneErrorCode::DispatchCapacity {
                reason: capacity.to_string(),
            },
        },
        crate::Error::NotLeader {
            vshard_id,
            leader_node,
            ..
        } => ClusterError::WrongOwner {
            vshard_id: vshard_id.as_u32(),
            expected_owner_node: (leader_node != 0).then_some(leader_node),
        },
        crate::Error::NoLeader { vshard_id } => ClusterError::WrongOwner {
            vshard_id: vshard_id.as_u32(),
            expected_owner_node: None,
        },
        // Every other error crosses in its typed wire form, so the
        // coordinator rebuilds it and renders its own SQLSTATE.
        other @ (crate::Error::RejectedConstraint { .. }
        | crate::Error::RejectedAuthz { .. }
        | crate::Error::OffsetRegression { .. }
        | crate::Error::ConflictRetry { .. }
        | crate::Error::CalvinSerializationConflict
        | crate::Error::CalvinParticipantError
        | crate::Error::TxnSnapshotTooOld { .. }
        | crate::Error::RejectedPrevalidation { .. }
        | crate::Error::RetryableRefusal { .. }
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
        | crate::Error::Ddl(_)
        | crate::Error::RemoteTyped { .. }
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
        | crate::Error::WalReadOnly { .. }) => {
            let detail = format!("{context}: {other}");
            ClusterError::ShardExecution {
                error: Box::new(
                    crate::control::cluster::data_plane_error_wire::execution_error_to_typed(other),
                ),
                detail,
            }
        }
    }
}

#[cfg(test)]
#[path = "refusal_tests.rs"]
mod tests;
