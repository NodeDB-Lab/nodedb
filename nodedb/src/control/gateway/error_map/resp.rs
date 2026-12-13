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
mod tests {
    use super::super::test_fixtures::{authz, deadline, internal, not_found, not_leader};
    use super::*;

    #[test]
    fn resp_not_leader() {
        let msg = GatewayErrorMap::to_resp(&not_leader());
        assert!(msg.starts_with("MOVED"));
    }

    #[test]
    fn resp_deadline() {
        let msg = GatewayErrorMap::to_resp(&deadline());
        assert!(msg.starts_with("TIMEOUT"));
    }

    #[test]
    fn resp_not_found() {
        let msg = GatewayErrorMap::to_resp(&not_found());
        assert!(msg.starts_with("NOTFOUND"));
    }

    #[test]
    fn resp_authz() {
        let msg = GatewayErrorMap::to_resp(&authz());
        assert!(msg.starts_with("NOPERM"));
    }

    #[test]
    fn resp_internal() {
        let msg = GatewayErrorMap::to_resp(&internal());
        assert!(msg.starts_with("ERR"));
    }

    #[test]
    fn resp_type_mismatch_is_wrongtype() {
        let err = Error::TypeMismatch {
            collection: "c".into(),
            key: "k".into(),
            detail: "key holds a bare value, not a hash".into(),
        };
        let msg = GatewayErrorMap::to_resp(&err);
        assert!(msg.starts_with("WRONGTYPE "), "{msg}");
    }

    #[test]
    fn resp_counter_faults_use_the_redis_error_text() {
        use crate::bridge::envelope::{CounterFault, ErrorCode};
        let cases = [
            (
                CounterFault::NotAnInteger,
                "ERR value is not an integer or out of range",
            ),
            (CounterFault::NotAFloat, "ERR value is not a valid float"),
            (
                CounterFault::IntegerOverflow,
                "ERR increment or decrement would overflow",
            ),
            (
                CounterFault::NonFinite,
                "ERR increment would produce NaN or Infinity",
            ),
        ];
        for (fault, expected) in cases {
            let err = Error::DataPlane(ErrorCode::CounterFault {
                collection: "counters".into(),
                fault,
            });
            assert_eq!(GatewayErrorMap::to_resp(&err), expected);
        }
    }

    #[test]
    fn to_resp_remote_typed_is_wired_to_helper() {
        use nodedb_types::error::ErrorCode;
        let err = Error::RemoteTyped {
            code: ErrorCode::CONSTRAINT_VIOLATION,
            message: "unique key clash".into(),
        };
        let msg = GatewayErrorMap::to_resp(&err);
        assert_eq!(msg, "CONSTRAINT unique key clash");
    }

    /// A variant with no arm of its own takes the prefix of its public code.
    #[test]
    fn resp_prefix_follows_the_public_code() {
        let err = Error::CrdtAdmissionTimeout {
            vshard_id: crate::types::VShardId::new(1),
            timeout_ms: 10,
        };
        assert!(GatewayErrorMap::to_resp(&err).starts_with("TIMEOUT "));
    }
}
