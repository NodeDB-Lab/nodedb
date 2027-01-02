// SPDX-License-Identifier: BUSL-1.1

//! Conversions between the crate error and the cluster wire error
//! `TypedClusterError`.

use crate::Error;

/// Preserve wire-level cluster classifications for local retry handling.
impl From<nodedb_cluster::rpc_codec::TypedClusterError> for Error {
    fn from(e: nodedb_cluster::rpc_codec::TypedClusterError) -> Self {
        use nodedb_cluster::rpc_codec::TypedClusterError;
        match e {
            TypedClusterError::NotLeader {
                group_id,
                leader_node_id,
                leader_addr,
                term,
            } => Error::NotLeader {
                // Clamp cluster-managed group IDs for vShard display.
                vshard_id: crate::types::VShardId::new(
                    (group_id as u32).min(crate::types::VShardId::COUNT - 1),
                ),
                leader_node: leader_node_id.unwrap_or(0),
                leader_addr: leader_addr.unwrap_or_default(),
                leader_term: term,
            },
            TypedClusterError::DescriptorMismatch { collection, .. } => {
                Error::RetryableSchemaChanged {
                    descriptor: collection,
                }
            }
            TypedClusterError::DeadlineExceeded { elapsed_ms } => {
                tracing::warn!(
                    elapsed_ms,
                    "a remote node reported the request's deadline exceeded"
                );
                Error::DeadlineExceeded {
                    request_id: crate::types::RequestId::new(0),
                }
            }
            // A remote shard's Data-Plane verdict, verbatim: rebuilding the
            // code keeps the SQLSTATE `error_classify` renders locally.
            TypedClusterError::DataPlane { code } => Error::DataPlane(code.into()),
            // A remote constraint refusal, verbatim: keeps 23502 vs 23505
            // distinct instead of collapsing both into one numeric class.
            TypedClusterError::RejectedConstraint {
                collection,
                constraint,
                detail,
            } => Error::RejectedConstraint {
                collection,
                constraint,
                detail,
            },
            // A routed Calvin abort, rebuilt as the error a local submit
            // returns for the same verdict.
            TypedClusterError::CalvinAborted { reason } => {
                crate::control::planner::calvin::calvin_abort_error(reason.into())
            }
            TypedClusterError::Internal { code, message } => {
                // An unclassified failure (code 0) keeps its message as `Internal`.
                match u16::try_from(code) {
                    Ok(code_u16) if code_u16 != 0 => Error::RemoteTyped {
                        code: nodedb_types::error::ErrorCode(code_u16),
                        message,
                    },
                    _ => Error::Internal { detail: message },
                }
            }
        }
    }
}

/// Build a `TypedClusterError::NotLeader` from an `Error::NotLeader`.
impl From<Error> for nodedb_cluster::rpc_codec::TypedClusterError {
    fn from(e: Error) -> Self {
        use nodedb_cluster::rpc_codec::TypedClusterError;
        match e {
            Error::NotLeader {
                vshard_id,
                leader_node,
                leader_addr,
                leader_term,
            } => TypedClusterError::NotLeader {
                group_id: vshard_id.as_u32() as u64,
                leader_node_id: if leader_node == 0 {
                    None
                } else {
                    Some(leader_node)
                },
                leader_addr: if leader_addr.is_empty() {
                    None
                } else {
                    Some(leader_addr)
                },
                term: leader_term,
            },
            Error::DeadlineExceeded { .. } => TypedClusterError::DeadlineExceeded { elapsed_ms: 0 },
            Error::QueryCancelled { .. } => TypedClusterError::DataPlane {
                code: nodedb_cluster::rpc_codec::DataPlaneErrorCode::QueryCancelled,
            },
            Error::RemoteTyped { code, message } => TypedClusterError::Internal {
                code: u32::from(code.0),
                message,
            },
            // Keep the verdict typed across a further hop instead of
            // degrading it to a numeric class on the second forward.
            Error::DataPlane(code) => TypedClusterError::DataPlane { code: code.into() },
            // A CRDT error crosses as its Data-Plane verdict, so its class
            // survives the hop instead of reading as a server fault.
            Error::Crdt(crdt) => TypedClusterError::DataPlane {
                code: crate::bridge::envelope::ErrorCode::from(&crdt).into(),
            },
            // Keep the constraint kind typed across a further hop, same as
            // a Data-Plane verdict, instead of flattening it to one code.
            Error::RejectedConstraint {
                collection,
                constraint,
                detail,
            } => TypedClusterError::RejectedConstraint {
                collection,
                constraint,
                detail,
            },
            // A Calvin abort keeps its verdict, so the coordinator answers the
            // SQLSTATE and message a local submit answers.
            Error::CalvinSerializationConflict => TypedClusterError::CalvinAborted {
                reason: nodedb_cluster::calvin::AbortReason::SerializationConflict,
            },
            Error::CalvinParticipantError => TypedClusterError::CalvinAborted {
                reason: nodedb_cluster::calvin::AbortReason::ParticipantError,
            },
            // A schema change stays retryable across the hop, with its
            // descriptor text.
            Error::RetryableSchemaChanged { descriptor } => TypedClusterError::DescriptorMismatch {
                collection: descriptor,
                expected_version: 0,
                actual_version: 0,
            },
            // A value refusal crosses as the Data-Plane verdict of the same
            // name, so the coordinator answers its exact SQLSTATE.
            Error::InvalidTextRepresentation { detail } => TypedClusterError::DataPlane {
                code: nodedb_cluster::rpc_codec::DataPlaneErrorCode::InvalidTextRepresentation {
                    detail,
                },
            },
            Error::DatatypeMismatch { detail } => TypedClusterError::DataPlane {
                code: nodedb_cluster::rpc_codec::DataPlaneErrorCode::DatatypeMismatch { detail },
            },
            Error::CardinalityViolation { detail } => TypedClusterError::DataPlane {
                code: nodedb_cluster::rpc_codec::DataPlaneErrorCode::CardinalityViolation {
                    detail,
                },
            },
            Error::InvalidDatetimeFormat { detail } => TypedClusterError::DataPlane {
                code: nodedb_cluster::rpc_codec::DataPlaneErrorCode::InvalidDatetimeFormat {
                    detail,
                },
            },
            Error::DatetimeFieldOverflow { detail } => TypedClusterError::DataPlane {
                code: nodedb_cluster::rpc_codec::DataPlaneErrorCode::DatetimeFieldOverflow {
                    detail,
                },
            },
            Error::InvalidArgumentForLogarithm { detail } => TypedClusterError::DataPlane {
                code: nodedb_cluster::rpc_codec::DataPlaneErrorCode::InvalidArgumentForLogarithm {
                    detail,
                },
            },
            Error::InvalidArgumentForPowerFunction { detail } => TypedClusterError::DataPlane {
                code:
                    nodedb_cluster::rpc_codec::DataPlaneErrorCode::InvalidArgumentForPowerFunction {
                        detail,
                    },
            },
            Error::Backpressure { engine } => TypedClusterError::DataPlane {
                code: nodedb_cluster::rpc_codec::DataPlaneErrorCode::Backpressure {
                    engine: engine.to_string(),
                },
            },
            // Every other error crosses as its public numeric code, so a
            // multi-hop forward keeps its class.
            other @ (Error::RejectedAuthz { .. }
            | Error::OffsetRegression { .. }
            | Error::ConflictRetry { .. }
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
            | Error::CrdtAdmissionTimeout { .. }
            | Error::NoLeader { .. }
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
            | Error::DispatchCapacity { .. }
            | Error::Storage { .. }
            | Error::ColdStorage { .. }
            | Error::Serialization { .. }
            | Error::Codec { .. }
            | Error::SegmentCorrupted { .. }
            | Error::MemoryExhausted { .. }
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
            | Error::TxnSnapshotTooOld { .. }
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
            | Error::WalReadOnly { .. }) => {
                crate::control::cluster::data_plane_error_wire::numeric_typed(other)
            }
        }
    }
}

#[cfg(test)]
#[path = "error_from_cluster_tests.rs"]
mod tests;
