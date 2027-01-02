// SPDX-License-Identifier: BUSL-1.1

//! The SQLSTATE table of every NodeDB `Error` variant.

use nodedb_types::error::sqlstate;

use super::error_map::error_to_sqlstate;
use super::numeric_sqlstate::numeric_code_to_sqlstate;
use crate::OllpExhaustedCause;

/// The SQLSTATE and message of `err`, as the error carries the message.
pub(super) fn sqlstate_of(err: &crate::Error) -> (&'static str, &'static str, String) {
    match err {
        crate::Error::BadRequest { detail } => ("ERROR", sqlstate::SYNTAX_ERROR, detail.clone()),
        crate::Error::BackupTenantMismatch { .. } => {
            ("ERROR", sqlstate::BACKUP_TENANT_MISMATCH, err.to_string())
        }
        crate::Error::BackupKeyMismatch => {
            ("ERROR", sqlstate::BACKUP_KEY_MISMATCH.0, err.to_string())
        }
        crate::Error::PlanError { detail } | crate::Error::PolicyUnenforceable { detail } => {
            ("ERROR", sqlstate::SYNTAX_ERROR, detail.clone())
        }
        crate::Error::CollectionNotFound { collection, .. } => (
            "ERROR",
            sqlstate::UNDEFINED_TABLE,
            format!("collection \"{collection}\" does not exist"),
        ),
        crate::Error::CollectionDeactivated { collection, .. } => (
            "ERROR",
            // UNDEFINED_TABLE is the canonical pg code; the distinct message
            // carries the UNDROP hint so client UX can surface a restore
            // button without a custom sqlstate.
            sqlstate::UNDEFINED_TABLE,
            format!(
                "collection \"{collection}\" was dropped and is within its retention \
                 window; restore it with `UNDROP COLLECTION {collection}` before \
                 it is hard-deleted"
            ),
        ),
        crate::Error::FeatureNotSupported { detail } => {
            ("ERROR", sqlstate::FEATURE_NOT_SUPPORTED, detail.clone())
        }
        crate::Error::NotInTransactionBlock { .. } => {
            ("ERROR", sqlstate::ACTIVE_SQL_TRANSACTION, err.to_string())
        }
        crate::Error::UndefinedFunction { name } => (
            "ERROR",
            sqlstate::UNDEFINED_FUNCTION,
            format!("function {name}(...) does not exist"),
        ),
        crate::Error::UndefinedObject { .. } => {
            ("ERROR", sqlstate::UNDEFINED_OBJECT, err.to_string())
        }
        crate::Error::VectorIndexNotFound { .. } => {
            ("ERROR", sqlstate::UNDEFINED_OBJECT, err.to_string())
        }
        crate::Error::DataPlane(crate::bridge::envelope::ErrorCode::VectorIndexNotFound {
            collection,
            column,
        }) => (
            "ERROR",
            sqlstate::UNDEFINED_OBJECT,
            format!("vector index on '{collection}' ({column}) does not exist"),
        ),

        crate::Error::ObjectNotInPrerequisiteState { detail, .. } => (
            "ERROR",
            sqlstate::OBJECT_NOT_IN_PREREQUISITE_STATE,
            detail.clone(),
        ),
        crate::Error::WrongObjectType { detail } => {
            ("ERROR", sqlstate::WRONG_OBJECT_TYPE, detail.clone())
        }
        crate::Error::UndefinedColumn { column } => (
            "ERROR",
            sqlstate::UNDEFINED_COLUMN,
            format!("column \"{column}\" does not exist"),
        ),
        crate::Error::TextColumn { fault, .. } => ("ERROR", fault.sqlstate(), err.to_string()),
        crate::Error::AmbiguousColumn { column } => (
            "ERROR",
            sqlstate::AMBIGUOUS_COLUMN,
            format!("column reference \"{column}\" is ambiguous"),
        ),
        crate::Error::UngroupedColumn { .. } | crate::Error::AggregateInClause { .. } => {
            ("ERROR", sqlstate::GROUPING_ERROR, err.to_string())
        }
        crate::Error::InvalidColumnReference { detail, .. } => {
            ("ERROR", sqlstate::INVALID_COLUMN_REFERENCE, detail.clone())
        }
        crate::Error::UndefinedOperator { detail } => {
            ("ERROR", sqlstate::UNDEFINED_FUNCTION, detail.clone())
        }
        crate::Error::InvalidFromReference { .. } => {
            ("ERROR", sqlstate::UNDEFINED_TABLE, err.to_string())
        }
        crate::Error::UnknownStrictField { .. } => {
            ("ERROR", sqlstate::UNDEFINED_COLUMN, err.to_string())
        }
        crate::Error::ReservedStrictField { .. } => {
            ("ERROR", sqlstate::DATA_EXCEPTION, err.to_string())
        }
        crate::Error::DivisionByZero => ("ERROR", sqlstate::DIVISION_BY_ZERO, err.to_string()),
        crate::Error::DataException { detail } => {
            ("ERROR", sqlstate::DATA_EXCEPTION, detail.clone())
        }
        crate::Error::InvalidArgumentForLogarithm { detail } => (
            "ERROR",
            sqlstate::INVALID_ARGUMENT_FOR_LOGARITHM,
            detail.clone(),
        ),
        crate::Error::InvalidArgumentForPowerFunction { detail } => (
            "ERROR",
            sqlstate::INVALID_ARGUMENT_FOR_POWER_FUNCTION,
            detail.clone(),
        ),
        crate::Error::MixedSrid { .. } => ("ERROR", sqlstate::DATA_EXCEPTION, err.to_string()),
        crate::Error::UnknownSrid { .. } => ("ERROR", sqlstate::DATA_EXCEPTION, err.to_string()),
        crate::Error::NumericValueOutOfRange { detail } => (
            "ERROR",
            sqlstate::NUMERIC_VALUE_OUT_OF_RANGE,
            detail.clone(),
        ),
        crate::Error::InvalidTextRepresentation { detail } => (
            "ERROR",
            sqlstate::INVALID_TEXT_REPRESENTATION,
            detail.clone(),
        ),
        crate::Error::DatatypeMismatch { detail } => {
            ("ERROR", sqlstate::DATATYPE_MISMATCH, detail.clone())
        }
        crate::Error::InvalidDatetimeFormat { detail } => {
            ("ERROR", sqlstate::INVALID_DATETIME_FORMAT, detail.clone())
        }
        crate::Error::DatetimeFieldOverflow { detail } => {
            ("ERROR", sqlstate::DATETIME_FIELD_OVERFLOW, detail.clone())
        }
        crate::Error::CardinalityViolation { detail } => {
            ("ERROR", sqlstate::CARDINALITY_VIOLATION, detail.clone())
        }
        crate::Error::InvalidLimitValue { .. } => {
            ("ERROR", sqlstate::INVALID_LIMIT_VALUE, err.to_string())
        }
        crate::Error::DocumentNotFound {
            collection,
            document_id,
        } => (
            "ERROR",
            sqlstate::NO_DATA,
            format!("document \"{document_id}\" not found in \"{collection}\""),
        ),
        crate::Error::RejectedConstraint {
            constraint, detail, ..
        } => (
            "ERROR",
            crate::control::server::shared::ddl::sqlstate::constraint_sqlstate(constraint),
            detail.clone(),
        ),
        // A resource limit, `54000` as PostgreSQL reports one.
        crate::Error::ExecutionLimitExceeded { .. } => {
            ("ERROR", sqlstate::PROGRAM_LIMIT_EXCEEDED, err.to_string())
        }
        // Control-Plane twins of Data-Plane codes take the SQLSTATE their
        // Data-Plane code has, so one condition answers one class wherever
        // it is detected.
        crate::Error::RejectedPrevalidation { .. } | crate::Error::InsufficientBalance { .. } => {
            ("ERROR", sqlstate::CHECK_VIOLATION, err.to_string())
        }
        crate::Error::RetryableRefusal { .. } => {
            ("ERROR", sqlstate::SERIALIZATION_FAILURE, err.to_string())
        }
        crate::Error::AppendOnlyViolation { .. } => {
            ("ERROR", sqlstate::APPEND_ONLY_VIOLATION, err.to_string())
        }
        crate::Error::BalanceViolation { .. } => {
            ("ERROR", sqlstate::BALANCE_VIOLATION, err.to_string())
        }
        crate::Error::PeriodLocked { .. } => ("ERROR", sqlstate::PERIOD_LOCKED, err.to_string()),
        crate::Error::PeriodLockMisconfigured { .. } => (
            "ERROR",
            sqlstate::PERIOD_LOCK_MISCONFIGURED,
            err.to_string(),
        ),
        crate::Error::RetentionViolation { .. } => {
            ("ERROR", sqlstate::RETENTION_VIOLATION, err.to_string())
        }
        crate::Error::LegalHoldActive { .. } => {
            ("ERROR", sqlstate::LEGAL_HOLD_ACTIVE, err.to_string())
        }
        crate::Error::StateTransitionViolation { .. } => (
            "ERROR",
            sqlstate::STATE_TRANSITION_VIOLATION,
            err.to_string(),
        ),
        crate::Error::TransitionCheckViolation { .. } => (
            "ERROR",
            sqlstate::TRANSITION_CHECK_VIOLATION,
            err.to_string(),
        ),
        crate::Error::TypeGuardViolation { .. } => {
            ("ERROR", sqlstate::TYPE_GUARD_VIOLATION, err.to_string())
        }
        crate::Error::TypeMismatch { .. } => ("ERROR", sqlstate::CANNOT_COERCE, err.to_string()),
        crate::Error::DeadlineExceeded { .. } => {
            ("ERROR", sqlstate::QUERY_CANCELED.0, err.to_string())
        }
        crate::Error::QueryCancelled { .. } => (
            "ERROR",
            sqlstate::QUERY_CANCELED.0,
            "canceling statement due to user request".into(),
        ),
        // Nothing ran, and a retry plans against caught-up state.
        crate::Error::AuthorizationStateBehind { .. } => {
            ("ERROR", sqlstate::STALE_READ_NOT_LEADER, err.to_string())
        }
        // Nothing was read, and a retry succeeds once a leader confirms a read
        // index this node has applied.
        crate::Error::LinearizableReadRefused { .. } => {
            ("ERROR", sqlstate::STALE_READ_NOT_LEADER, err.to_string())
        }
        // Nothing was applied, and a retry succeeds once the group's majority
        // is reachable again.
        crate::Error::GroupQuorumUnavailable { .. } => {
            ("ERROR", sqlstate::LOCK_NOT_AVAILABLE, err.to_string())
        }
        // Nothing was proposed, and a retry succeeds once the metadata group
        // has a leader that takes the proposal.
        crate::Error::MetadataLeaderUnavailable => {
            ("ERROR", sqlstate::LOCK_NOT_AVAILABLE, err.to_string())
        }
        // Nothing was restored, and a retry succeeds once a replica of the
        // group answers.
        crate::Error::GroupMarksUnavailable { .. } => {
            ("ERROR", sqlstate::LOCK_NOT_AVAILABLE, err.to_string())
        }
        // Nothing was captured, and a retry succeeds once the group's
        // leadership settles.
        crate::Error::BackupCaptureMoved { .. } => {
            ("ERROR", sqlstate::LOCK_NOT_AVAILABLE, err.to_string())
        }
        crate::Error::ConflictRetry { .. } => {
            ("ERROR", sqlstate::SERIALIZATION_FAILURE, err.to_string())
        }
        // A cross-shard Calvin OCC abort is a serialization failure — the client
        // must retry the whole transaction.
        crate::Error::CalvinSerializationConflict => {
            ("ERROR", sqlstate::SERIALIZATION_FAILURE, err.to_string())
        }
        // A block whose snapshot outlived the age limit retries at a fresh
        // snapshot.
        crate::Error::TxnSnapshotTooOld { .. } => {
            ("ERROR", sqlstate::SERIALIZATION_FAILURE, err.to_string())
        }
        // A participant error aborted the transaction before any read-set was
        // validated, so it is NOT a serialization conflict. TRANSACTION_ROLLBACK
        // (40000) keeps it in the retryable class 40 without claiming 40001.
        crate::Error::CalvinParticipantError => {
            ("ERROR", sqlstate::TRANSACTION_ROLLBACK, err.to_string())
        }
        // A descriptor changed under the statement and the server's own
        // retries ran out. The client retries the statement, so it takes
        // SERIALIZATION_FAILURE (40001), the SQLSTATE drivers retry on.
        crate::Error::RetryableSchemaChanged { .. } => {
            ("ERROR", sqlstate::SERIALIZATION_FAILURE, err.to_string())
        }
        // Another owner took the DDL preparation lease first, so the DDL
        // changed nothing. The client retries the statement.
        crate::Error::MetadataDdlSuperseded { .. } => {
            ("ERROR", sqlstate::SERIALIZATION_FAILURE, err.to_string())
        }
        // The session's bearer token expired. The client re-authenticates.
        crate::Error::SessionTokenExpired => {
            ("ERROR", sqlstate::AUTH_TOKEN_EXPIRED.0, err.to_string())
        }
        // The session's bearer token was revoked. The client re-authenticates.
        crate::Error::SessionTokenRevoked => {
            ("ERROR", sqlstate::AUTH_TOKEN_EXPIRED.0, err.to_string())
        }
        crate::Error::CloneWriteRequiresMaterialize { .. } => (
            "ERROR",
            sqlstate::CLONE_WRITE_REQUIRES_MATERIALIZE.0,
            err.to_string(),
        ),
        crate::Error::RejectedAuthz { .. } => {
            ("ERROR", sqlstate::INSUFFICIENT_PRIVILEGE, err.to_string())
        }
        // A rate-limit rejection is transient/retryable, distinct from a
        // credential or privilege failure. TOO_MANY_CONNECTIONS (53300) is the
        // canonical retryable code clients recognise.
        crate::Error::RateExceeded { .. } => {
            ("ERROR", sqlstate::TOO_MANY_CONNECTIONS, err.to_string())
        }
        // A dispatcher capacity refusal enqueued nothing. SERVER_OVERLOAD
        // (57P03) is transient: the client retries after a backoff.
        crate::Error::DispatchCapacity { .. } => {
            ("ERROR", sqlstate::SERVER_OVERLOAD, err.to_string())
        }
        crate::Error::MemoryExhausted { .. } => ("ERROR", sqlstate::OUT_OF_MEMORY, err.to_string()),
        crate::Error::Backpressure { .. } => ("ERROR", sqlstate::OUT_OF_MEMORY, err.to_string()),
        // A cross-collection write refused because source and target are not
        // co-resident is a not-yet-supported operation, NOT a transient/internal
        // fault — surface FEATURE_NOT_SUPPORTED (0A000) so clients do not retry.
        crate::Error::CrossCollectionNotColocated { .. } => {
            ("ERROR", sqlstate::FEATURE_NOT_SUPPORTED, err.to_string())
        }
        crate::Error::NoLeader { .. } => ("ERROR", sqlstate::LOCK_NOT_AVAILABLE, err.to_string()),
        // DATABASE_DROPPED (57P04) — the closest Postgres canonical code for
        // "try again later, different node". Client libraries that recognise
        // the 57P* family treat this as retryable transient unavailability,
        // which is exactly the semantics we want. The message carries the
        // hinted leader address so an operator inspecting logs can see the
        // redirect target.
        crate::Error::NotLeader { leader_addr, .. } => (
            "ERROR",
            sqlstate::DATABASE_DROPPED,
            format!("cluster in leader election; leader hint: {leader_addr}"),
        ),
        // OLLP retry exhaustion is retryable only when it exhausted on real
        // drift. A pre-admission cause keeps ITS OWN sqlstate — telling a client
        // to retry a deterministic failure burns another round trip — and a
        // refused admission gate is transient like any other load rejection.
        crate::Error::OllpExhausted { cause, .. } => match cause {
            OllpExhaustedCause::PredicateDrift => {
                ("ERROR", sqlstate::SERIALIZATION_FAILURE, err.to_string())
            }
            OllpExhaustedCause::PreAdmission(inner) => {
                let (severity, code, _) = error_to_sqlstate(inner);
                (severity, code, err.to_string())
            }
            OllpExhaustedCause::AdmissionRefused { .. } => {
                ("ERROR", sqlstate::TOO_MANY_CONNECTIONS, err.to_string())
            }
        },
        crate::Error::RemoteTyped { code, message } => {
            ("ERROR", numeric_code_to_sqlstate(*code), message.clone())
        }
        // A materialized-sum join key that names no target row breaks the
        // balance invariant, so it carries the same SQLSTATE the Data Plane's
        // `BalanceViolation` does rather than a generic internal error.
        crate::Error::MaterializedSumTargetNotFound { .. } => {
            ("ERROR", sqlstate::BALANCE_VIOLATION, err.to_string())
        }
        // A Data Plane verdict that travelled back as a typed code keeps the
        // SQLSTATE it has on the direct dispatch path.
        crate::Error::DataPlane(code) => {
            crate::control::server::shared::ddl::sqlstate::error_code_to_sqlstate(code)
        }
        // A CRDT error renders the SQLSTATE of its Data-Plane verdict. Only
        // a server fault renders `XX000`.
        crate::Error::Crdt(crdt) => {
            crate::control::server::shared::ddl::sqlstate::error_code_to_sqlstate(
                &crate::bridge::envelope::ErrorCode::from(crdt),
            )
        }
        crate::Error::Shaping(e) => (
            "ERROR",
            numeric_code_to_sqlstate(e.code()),
            e.message().to_string(),
        ),
        // A DDL error keeps the exact SQLSTATE its statement reports.
        crate::Error::Ddl(ddl) => (
            "ERROR",
            crate::control::server::shared::ddl::static_sqlstate::static_sqlstate(&ddl.sqlstate),
            ddl.message.clone(),
        ),
        // The DDL path renders a regressed consumer offset as an invalid
        // parameter value, so the typed error takes that class too.
        crate::Error::OffsetRegression { .. } => {
            ("ERROR", sqlstate::INVALID_PARAMETER_VALUE, err.to_string())
        }
        // A full admission queue or exhausted session cap is a rate/connection refusal (`53300`).
        crate::Error::VShardAdmissionCapacityExceeded { .. }
        | crate::Error::SessionCapExceeded { .. }
        | crate::Error::UserConnectionCapExceeded { .. } => {
            ("ERROR", sqlstate::TOO_MANY_CONNECTIONS, err.to_string())
        }
        // The CRDT frontier kept moving. The client retries the write.
        crate::Error::CrdtAdmissionRetriesExhausted { .. } => {
            ("ERROR", sqlstate::SERIALIZATION_FAILURE, err.to_string())
        }
        crate::Error::CrdtAdmissionTimeout { .. } => {
            ("ERROR", sqlstate::QUERY_CANCELED.0, err.to_string())
        }
        // Statements refused inside an explicit transaction block share
        // the class of `NotInTransactionBlock`.
        crate::Error::CrdtApplyForbiddenInTransaction
        | crate::Error::CrossShardInExplicitTransaction => {
            ("ERROR", sqlstate::ACTIVE_SQL_TRANSACTION, err.to_string())
        }
        // Each variant here has the public code `BAD_REQUEST`, so pgwire
        // renders the class that code renders on native and across nodes.
        crate::Error::CrdtAdmissionInvalidPlan { .. }
        | crate::Error::CrdtAdmissionCallerFence
        | crate::Error::CrdtApplyRequiresAdmission
        | crate::Error::LimitExceeded { .. }
        | crate::Error::Promql(_)
        | crate::Error::SequencerUnavailable
        | crate::Error::SessionIdleTimeout
        | crate::Error::SessionKilledByAdmin
        | crate::Error::SessionUserDropped
        | crate::Error::OidcProviderTenantUnavailable { .. }
        | crate::Error::ExternalRoleUndefined { .. }
        | crate::Error::OidcNoDefaultDatabase { .. }
        | crate::Error::RoleInheritanceCycle { .. }
        | crate::Error::RoleInheritanceDepthExceeded { .. } => {
            ("ERROR", sqlstate::SYNTAX_ERROR, err.to_string())
        }
        crate::Error::DependentObjectsExist { .. } | crate::Error::RoleInUse { .. } => (
            "ERROR",
            sqlstate::DEPENDENT_OBJECTS_STILL_EXIST,
            err.to_string(),
        ),
        crate::Error::QuotaOvercommit { .. } => {
            ("ERROR", sqlstate::QUOTA_OVERCOMMIT, err.to_string())
        }
        crate::Error::TenantVectorDimExceeded { .. }
        | crate::Error::TenantGraphDepthExceeded { .. } => {
            ("ERROR", sqlstate::QUOTA_EXCEEDED, err.to_string())
        }
        crate::Error::StorageQuotaExceeded { .. } | crate::Error::WalReadOnly { .. } => {
            ("ERROR", sqlstate::DISK_FULL, err.to_string())
        }
        crate::Error::MirrorReadOnly { .. } | crate::Error::ReadOnlyTransaction { .. } => (
            "ERROR",
            sqlstate::READ_ONLY_SQL_TRANSACTION,
            err.to_string(),
        ),
        crate::Error::MirrorSyncTimeout { .. } => {
            ("ERROR", sqlstate::MIRROR_SYNC_TIMEOUT, err.to_string())
        }
        // The client redirects the strong read to the source cluster.
        crate::Error::StaleReadNotLeader { .. } => {
            ("ERROR", sqlstate::STALE_READ_NOT_LEADER, err.to_string())
        }
        // The write committed and its result is gone, or its outcome is
        // unknown. The code base has no class for either, and the standard
        // ones (`08007`, `40003`) sit in classes drivers and pools retry.
        // Class `XX` is never treated as transient, so no client re-proposes
        // a write that can have committed.
        crate::Error::CommittedResultUnavailable { .. }
        | crate::Error::ProposalOutcomeUnknown { .. }
        | crate::Error::MetadataGroupGone { .. } => {
            ("ERROR", sqlstate::INTERNAL_ERROR, err.to_string())
        }
        // Server-side faults and system defects. The client can act on none
        // of them, and their public codes are internal classes.
        crate::Error::MaterializedSumResolutionMissing { .. }
        | crate::Error::RetryableLeaderChange { .. }
        | crate::Error::Wal(_)
        | crate::Error::Dispatch { .. }
        | crate::Error::Storage { .. }
        | crate::Error::ColdStorage { .. }
        | crate::Error::Serialization { .. }
        | crate::Error::Codec { .. }
        | crate::Error::SegmentCorrupted { .. }
        | crate::Error::Io(_)
        | crate::Error::Config { .. }
        | crate::Error::Encryption { .. }
        | crate::Error::Bridge { .. }
        | crate::Error::VersionCompat { .. }
        | crate::Error::RestoreTargetNotEmpty { .. }
        | crate::Error::RestoreVerificationFailed { .. }
        | crate::Error::Internal { .. }
        | crate::Error::DescriptorVersionAnomaly { .. }
        | crate::Error::CatalogIntegrityViolation { .. }
        | crate::Error::CollectionUnstamped { .. }
        | crate::Error::ConstraintScope { .. }
        | crate::Error::CascadeCycle { .. } => ("ERROR", sqlstate::INTERNAL_ERROR, err.to_string()),
    }
}
