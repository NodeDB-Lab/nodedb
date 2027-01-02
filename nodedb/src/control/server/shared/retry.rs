// SPDX-License-Identifier: BUSL-1.1

//! Transparent statement retry for `RetryableSchemaChanged`.
//!
//! A descriptor lease drain is a barrier the DDL path runs before committing
//! the next `descriptor_version`. Statement setup can observe it in two places:
//! the planner's catalog read (`SqlCatalogError::RetryableSchemaChanged`) and
//! the post-planning lease acquisition (`SharedState::acquire_plan_lease_scope`).
//! Both surface `crate::Error::RetryableSchemaChanged`, and both sit inside the
//! SAME retried unit. A drain that starts between them is the race this loop
//! absorbs.
//!
//! The retry re-runs the whole setup unit, parsing included.
//!
//! ## Waiting
//!
//! A drain lasts as long as its DDL needs: the drain start commits, every
//! statement holding the prior version finishes, this node's idle lease
//! release commits, and the DDL's own entry commits and applies. Each step is
//! a metadata Raft round trip, so a loaded node can take seconds. The loop
//! therefore waits until the statement deadline, never a fixed budget. It
//! ends with the last retryable error only once that deadline passes.
//!
//! Between attempts the loop waits for a drain on this node to end. A drain
//! end fires once the entry that ended it applied all its effects, so the next
//! attempt plans against the new descriptor version. A bounded pause covers a
//! retryable cause no drain end marks, such as a full lease holder table.
//!
//! ## Holds the connection keeps
//!
//! A failed attempt keeps no hold: a planner refusal takes none, and a refused
//! admission gives its reservations back before it returns. A hold the same
//! connection keeps outside the attempt is different. An open transaction's
//! buffered writes and an open cursor are examples. The drain waits for that
//! hold, and the hold cannot end while the connection waits for the drain.
//! The loop returns the error at once in that case, so the client can end the
//! transaction or cursor that holds the drain open.
//!
//! The wait is per statement. A caller wraps its setup unit exactly once.

use std::time::Duration;

use crate::control::lease::{DescriptorDrainTracker, LeaseHolders};
use crate::control::server::shared::session::StatementDeadline;
use crate::control::state::SharedState;
use crate::error::Error;

/// The first pause between attempts. Each later pause doubles it.
const FIRST_PAUSE: Duration = Duration::from_millis(50);

/// The longest pause between attempts. A drain end on this node ends a pause
/// early.
const MAX_PAUSE: Duration = Duration::from_millis(400);

/// What a retried unit waits on between attempts, and until when.
pub struct DrainWait<'a> {
    drains: &'a DescriptorDrainTracker,
    holders: &'a LeaseHolders,
    deadline: StatementDeadline,
    /// The connection running the statement, `None` outside a connection.
    owner: Option<u64>,
}

impl<'a> DrainWait<'a> {
    /// Wait on `state`'s drains until the running statement's deadline.
    pub fn of_statement(state: &'a SharedState) -> Self {
        Self::until(state, StatementDeadline::of_statement(state))
    }

    /// Wait on `state`'s drains until `deadline`.
    pub fn until(state: &'a SharedState, deadline: StatementDeadline) -> Self {
        Self::new(&state.lease_drain, &state.lease_runtime.holders, deadline)
    }

    /// Wait on `drains` until `deadline`. `holders` names the holds the
    /// connection running on this task keeps.
    pub fn new(
        drains: &'a DescriptorDrainTracker,
        holders: &'a LeaseHolders,
        deadline: StatementDeadline,
    ) -> Self {
        Self {
            drains,
            holders,
            deadline,
            owner: crate::control::server::shared::session::hold_owner::current(),
        }
    }

    /// Whether this connection keeps a hold that an active drain waits for.
    fn connection_holds_a_drain_open(&self) -> bool {
        self.owner
            .is_some_and(|owner| self.holders.owner_blocks_drain(owner, self.drains))
    }
}

/// Classification hook for the retry loop.
///
/// Implemented by every error type a retried setup unit can fail with, so a
/// protocol-specific error wrapper stays retry-aware without the loop having to
/// sniff rendered SQLSTATE codes.
pub trait RetryableSchemaChange {
    /// The descriptor whose schema change makes this error retryable, or
    /// `None` when the failure is terminal.
    fn retryable_descriptor(&self) -> Option<&str>;
}

impl RetryableSchemaChange for Error {
    fn retryable_descriptor(&self) -> Option<&str> {
        // Deliberately narrow: only the descriptor-version race is retryable.
        // Widening this to other transient-looking variants will silently
        // re-run statements whose failure is real.
        match self {
            Error::RetryableSchemaChanged { descriptor } => Some(descriptor.as_str()),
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
            | Error::VectorIndexNotFound { .. }
            | Error::CollectionNotFound { .. }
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
            | Error::RemoteTyped { .. }
            | Error::DescriptorVersionAnomaly { .. }
            | Error::CollectionUnstamped { .. }
            | Error::ConstraintScope { .. }
            | Error::CatalogIntegrityViolation { .. }
            | Error::DataPlane(_)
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
            | Error::WalReadOnly { .. } => None,
        }
    }
}

/// Run `op` until it succeeds, fails terminally, or the deadline of `wait`
/// passes. Retries only while the error classifies as a retryable schema
/// change. Any other error is returned at once.
///
/// A retryable error is returned without a wait when the deadline has passed,
/// or when the connection keeps a hold an active drain waits for.
///
/// The closure takes no arguments. Callers capture whatever context they need
/// (sql text, tenant_id, security context). The closure is `async` so it can
/// `.await` the planner.
pub async fn retry_on_schema_change<F, Fut, T, E>(wait: DrainWait<'_>, mut op: F) -> Result<T, E>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, E>>,
    E: RetryableSchemaChange,
{
    let deadline = wait.deadline.tokio_instant();
    let mut pause = FIRST_PAUSE;
    let mut attempt = 0usize;
    loop {
        // Enabled before the attempt, so a drain that ends while the attempt
        // runs still wakes the wait after it.
        let drain_ended = wait.drains.drain_ended();
        tokio::pin!(drain_ended);
        drain_ended.as_mut().enable();
        let error = match op().await {
            Ok(value) => return Ok(value),
            Err(error) => error,
        };
        let Some(descriptor) = error.retryable_descriptor() else {
            return Err(error);
        };
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Err(error);
        }
        if wait.connection_holds_a_drain_open() {
            tracing::debug!(
                attempt,
                descriptor,
                "not waiting out a drain this connection holds open"
            );
            return Err(error);
        }
        tracing::debug!(attempt, descriptor, "waiting out a schema change");
        tokio::select! {
            _ = drain_ended.as_mut() => {}
            _ = tokio::time::sleep_until((now + pause).min(deadline)) => {}
        }
        pause = pause.saturating_mul(2).min(MAX_PAUSE);
        attempt = attempt.saturating_add(1);
    }
}

#[cfg(test)]
#[path = "retry_tests.rs"]
mod tests;
