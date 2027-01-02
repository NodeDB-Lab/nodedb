// SPDX-License-Identifier: BUSL-1.1

//! Deterministic sync-frame refusal classification and sequence consumption.
//!
//! When a session rejects a frame deterministically before any core gate runs
//! (or catches a deterministic Data-Plane refusal returned past dispatch),
//! [`settle_dispatch_error`] proposes `MetaOp::SyncRefuse`. The core consumes
//! the sequence cleanly so resends do not stall the stream, while transient,
//! storage, budget, serialization, and leader errors return `None` to preserve
//! retry safety.

use async_trait::async_trait;
use nodedb_types::sync::violation::ViolationType;
use nodedb_types::sync::wire::SyncProvenance;

use super::ack_decode::{EngineAckWire, decode_core_ack, decode_core_error};
use crate::bridge::envelope::ErrorCode;
use crate::sync_refusal_classify::{classify_constraint, classify_sync_refusal};
use crate::types::TenantId;

/// The violation a deterministic refusal of a sync frame on `collection`
/// reports, or `None` for any non-terminal error.
pub(super) fn deterministic_refusal(
    error: &crate::Error,
    collection: &str,
) -> Option<ViolationType> {
    match error {
        crate::Error::RejectedAuthz { .. }
        | crate::Error::PolicyUnenforceable { .. }
        | crate::Error::BackupKeyMismatch => Some(ViolationType::PermissionDenied),
        crate::Error::CollectionNotFound { .. } | crate::Error::CollectionDeactivated { .. } => {
            Some(ViolationType::CollectionNotFound {
                collection: collection.to_owned(),
            })
        }
        crate::Error::RejectedConstraint {
            constraint, detail, ..
        } => Some(classify_constraint(constraint, detail, collection)),
        crate::Error::AppendOnlyViolation { detail, .. }
        | crate::Error::BalanceViolation { detail, .. }
        | crate::Error::PeriodLocked { detail, .. }
        | crate::Error::StateTransitionViolation { detail, .. }
        | crate::Error::TransitionCheckViolation { detail, .. }
        | crate::Error::ExecutionLimitExceeded { detail } => {
            Some(ViolationType::ConstraintViolation {
                detail: detail.clone(),
            })
        }
        crate::Error::MaterializedSumTargetNotFound { .. } | crate::Error::LimitExceeded { .. } => {
            Some(ViolationType::ConstraintViolation {
                detail: error.to_string(),
            })
        }
        crate::Error::QuotaOvercommit { field, detail } => {
            Some(ViolationType::ConstraintViolation {
                detail: format!("{field}: {detail}"),
            })
        }
        crate::Error::RejectedPrevalidation { reason, .. } => {
            Some(ViolationType::SchemaViolation {
                field: collection.to_owned(),
                reason: reason.clone(),
            })
        }
        crate::Error::BadRequest { detail }
        | crate::Error::PlanError { detail }
        | crate::Error::FeatureNotSupported { detail }
        | crate::Error::WrongObjectType { detail }
        | crate::Error::InvalidColumnReference { detail, .. }
        | crate::Error::UndefinedOperator { detail }
        | crate::Error::DataException { detail }
        | crate::Error::InvalidArgumentForLogarithm { detail }
        | crate::Error::InvalidArgumentForPowerFunction { detail }
        | crate::Error::NumericValueOutOfRange { detail }
        | crate::Error::InvalidTextRepresentation { detail }
        | crate::Error::DatatypeMismatch { detail }
        | crate::Error::InvalidDatetimeFormat { detail }
        | crate::Error::DatetimeFieldOverflow { detail }
        | crate::Error::CardinalityViolation { detail } => Some(ViolationType::SchemaViolation {
            field: collection.to_owned(),
            reason: detail.clone(),
        }),
        crate::Error::TypeGuardViolation { detail, .. }
        | crate::Error::TypeMismatch { detail, .. } => Some(ViolationType::SchemaViolation {
            field: collection.to_owned(),
            reason: detail.clone(),
        }),
        crate::Error::UndefinedFunction { .. }
        | crate::Error::UndefinedColumn { .. }
        | crate::Error::TextColumn { .. }
        | crate::Error::AmbiguousColumn { .. }
        | crate::Error::UngroupedColumn { .. }
        | crate::Error::AggregateInClause { .. }
        | crate::Error::InvalidFromReference { .. }
        | crate::Error::UnknownStrictField { .. }
        | crate::Error::ReservedStrictField { .. }
        | crate::Error::DivisionByZero
        | crate::Error::MixedSrid { .. }
        | crate::Error::UnknownSrid { .. }
        | crate::Error::InvalidLimitValue { .. }
        | crate::Error::UndefinedObject { .. }
        | crate::Error::OffsetRegression { .. }
        | crate::Error::BackupTenantMismatch { .. }
        | crate::Error::Promql(_) => Some(ViolationType::SchemaViolation {
            field: collection.to_owned(),
            reason: error.to_string(),
        }),
        crate::Error::Crdt(crdt) => match ErrorCode::from(crdt) {
            ErrorCode::RejectedAuthz { .. } => Some(ViolationType::PermissionDenied),
            other => classify_sync_refusal(&other, collection),
        },
        crate::Error::OllpExhausted { cause, .. } => match cause {
            crate::OllpExhaustedCause::PreAdmission(inner) => {
                deterministic_refusal(inner, collection)
            }
            crate::OllpExhaustedCause::PredicateDrift
            | crate::OllpExhaustedCause::AdmissionRefused { .. } => None,
        },
        crate::Error::DataPlane(code) => match code {
            ErrorCode::RejectedAuthz { .. } => Some(ViolationType::PermissionDenied),
            ErrorCode::NotFound => Some(ViolationType::CollectionNotFound {
                collection: collection.to_owned(),
            }),
            other => classify_sync_refusal(other, collection),
        },
        crate::Error::Storage { .. }
        | crate::Error::ColdStorage { .. }
        | crate::Error::Io(_)
        | crate::Error::Wal(_)
        | crate::Error::Serialization { .. }
        | crate::Error::Codec { .. }
        | crate::Error::SegmentCorrupted { .. }
        | crate::Error::MemoryExhausted { .. }
        | crate::Error::Backpressure { .. }
        | crate::Error::RetryableRefusal { .. }
        | crate::Error::Internal { .. }
        | crate::Error::Bridge { .. }
        | crate::Error::Dispatch { .. }
        | crate::Error::DispatchCapacity { .. }
        | crate::Error::DeadlineExceeded { .. }
        | crate::Error::QueryCancelled { .. }
        | crate::Error::ConflictRetry { .. }
        | crate::Error::CalvinSerializationConflict
        | crate::Error::CalvinParticipantError
        | crate::Error::TxnSnapshotTooOld { .. }
        | crate::Error::RateExceeded { .. }
        | crate::Error::DocumentNotFound { .. }
        | crate::Error::VShardAdmissionCapacityExceeded { .. }
        | crate::Error::CrdtAdmissionRetriesExhausted { .. }
        | crate::Error::CrdtApplyForbiddenInTransaction
        | crate::Error::NotInTransactionBlock { .. }
        | crate::Error::CrdtAdmissionTimeout { .. }
        | crate::Error::NoLeader { .. }
        | crate::Error::NotLeader { .. }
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
        | crate::Error::Config { .. }
        | crate::Error::Encryption { .. }
        | crate::Error::VersionCompat { .. }
        | crate::Error::RestoreTargetNotEmpty { .. }
        | crate::Error::RestoreVerificationFailed { .. }
        | crate::Error::Shaping(_)
        | crate::Error::RemoteTyped { .. }
        | crate::Error::Ddl(_)
        | crate::Error::DescriptorVersionAnomaly { .. }
        | crate::Error::CollectionUnstamped { .. }
        | crate::Error::ConstraintScope { .. }
        | crate::Error::CatalogIntegrityViolation { .. }
        | crate::Error::MaterializedSumResolutionMissing { .. }
        | crate::Error::CascadeCycle { .. }
        | crate::Error::SequencerUnavailable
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
        | crate::Error::DependentObjectsExist { .. }
        | crate::Error::RoleInUse { .. }
        | crate::Error::ObjectNotInPrerequisiteState { .. }
        | crate::Error::RetentionViolation { .. }
        | crate::Error::LegalHoldActive { .. }
        | crate::Error::PeriodLockMisconfigured { .. }
        | crate::Error::InsufficientBalance { .. }
        | crate::Error::TenantVectorDimExceeded { .. }
        | crate::Error::TenantGraphDepthExceeded { .. }
        | crate::Error::StorageQuotaExceeded { .. }
        | crate::Error::RoleInheritanceCycle { .. }
        | crate::Error::RoleInheritanceDepthExceeded { .. }
        | crate::Error::MirrorReadOnly { .. }
        | crate::Error::ReadOnlyTransaction { .. }
        | crate::Error::MirrorSyncTimeout { .. }
        | crate::Error::StaleReadNotLeader { .. }
        | crate::Error::WalReadOnly { .. }
        | crate::Error::CrdtAdmissionInvalidPlan { .. }
        | crate::Error::CrdtAdmissionCallerFence
        | crate::Error::CrdtApplyRequiresAdmission
        | crate::Error::CloneWriteRequiresMaterialize { .. }
        | crate::Error::VectorIndexNotFound { .. }
        | crate::Error::CrossCollectionNotColocated { .. } => None,
    }
}

/// Consumes the sequence of a frame the session refused.
#[async_trait]
pub trait SyncRefusalDispatcher: Send + Sync {
    /// Propose `MetaOp::SyncRefuse` for `provenance` with `violation`.
    async fn refuse(
        &self,
        tenant_id: TenantId,
        collection: &str,
        provenance: SyncProvenance,
        violation: ViolationType,
    ) -> crate::Result<Vec<u8>>;
}

/// The ack a sync frame earns when dispatch failed with `error`.
///
/// - A typed core verdict keeps its own frontier.
/// - A [`deterministic_refusal`] consumes the sequence via `dispatcher`.
/// - Any other error returns `None`, closing the session to retry.
pub(super) async fn settle_dispatch_error<D: SyncRefusalDispatcher + ?Sized>(
    dispatcher: &D,
    tenant_id: TenantId,
    collection: &str,
    provenance: SyncProvenance,
    error: &crate::Error,
) -> Option<EngineAckWire> {
    if let Some(wire) = decode_core_error(error) {
        return Some(wire);
    }
    let violation = deterministic_refusal(error, collection)?;
    match dispatcher
        .refuse(tenant_id, collection, provenance, violation)
        .await
    {
        Ok(payload) => decode_core_ack(&payload),
        Err(refusal_error) => {
            tracing::error!(
                %collection,
                error = %refusal_error,
                "sync refusal dispatch returned an error; closing without a verdict"
            );
            decode_core_error(&refusal_error)
        }
    }
}

#[cfg(test)]
#[path = "authz_refusal_tests.rs"]
mod tests;
