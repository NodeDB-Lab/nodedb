// SPDX-License-Identifier: BUSL-1.1

//! Failure taxonomy for DEFINE EVENT THEN actions.
//!
//! An action renders a template into SQL, plans it, takes descriptor leases,
//! and runs its tasks as one transaction. Each of those can fail differently,
//! and only some failures can be tried again — the distinction decides
//! whether a failed action is queued for retry or reported and dropped.

use crate::control::system_txn::SystemTxnError;

/// Why a DEFINE EVENT THEN action template did not become executable SQL.
///
/// Both cases mean the template is malformed in a way that can change what
/// the rendered statement does, so rendering refuses rather than guessing.
#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
pub enum TriggerRenderError {
    #[error("unterminated block comment in event trigger action")]
    UnterminatedBlockComment,

    #[error("event trigger placeholders must not be manually quoted")]
    QuotedPlaceholder,

    #[error("unterminated quoted region in event trigger action")]
    UnterminatedQuote,

    #[error("unterminated dollar quote in event trigger action")]
    UnterminatedDollarQuote,

    #[error("invalid UTF-8 boundary in event trigger action")]
    InvalidUtf8Boundary,
}

/// Why one DEFINE EVENT THEN action did not run to completion.
#[derive(Debug, thiserror::Error)]
pub enum TriggerActionError {
    /// The action template cannot be rendered into executable SQL.
    #[error("trigger action rejected: {source}")]
    Rejected {
        #[source]
        source: TriggerRenderError,
    },

    /// Planning the rendered SQL failed.
    #[error("trigger action planning failed: {source}")]
    Plan {
        #[source]
        source: crate::Error,
    },

    /// Descriptor lease admission refused the plan.
    #[error("trigger action refused by descriptor lease admission: {source}")]
    LeaseAdmission {
        #[source]
        source: crate::Error,
    },

    /// The action's durable audit record did not land, so the action did not run.
    #[error("trigger action audit record failed: {source}")]
    AuditIntent {
        #[source]
        source: crate::Error,
    },

    /// The action's transaction did not commit, so it applied nothing.
    #[error("trigger action transaction failed: {source}")]
    Transaction {
        #[source]
        source: SystemTxnError,
    },

    /// Whether an earlier firing of the event already applied the action
    /// was unreadable, so the action did not run.
    #[error("trigger action applied-key lookup failed: {source}")]
    AppliedLookup {
        #[source]
        source: crate::Error,
    },
}

impl From<TriggerActionError> for crate::Error {
    /// Preserve the underlying error where the action carried one, so a
    /// retryable failure does not flatten into an opaque internal error on
    /// its way out of the Event Plane.
    fn from(e: TriggerActionError) -> Self {
        match e {
            TriggerActionError::Rejected { source } => crate::Error::BadRequest {
                detail: source.to_string(),
            },
            TriggerActionError::Plan { source }
            | TriggerActionError::LeaseAdmission { source }
            | TriggerActionError::AuditIntent { source }
            | TriggerActionError::AppliedLookup { source } => source,
            // The transaction error keeps its class: its statement or commit
            // error, or the Data-Plane verdict that aborted the commit.
            TriggerActionError::Transaction { source } => source.into(),
        }
    }
}

impl TriggerActionError {
    /// Whether re-running the whole action is safe.
    ///
    /// Safe unless the template itself is malformed: the same template renders
    /// the same way every time, so a rendering failure never becomes a
    /// success. Every other failure leaves nothing applied — the action's
    /// tasks commit as one transaction — so re-running repeats no side
    /// effect.
    pub fn is_retryable(&self) -> bool {
        match self {
            // A failed transaction applied nothing at all, so there is never
            // a partial application to duplicate by running it again.
            Self::Plan { .. }
            | Self::LeaseAdmission { .. }
            | Self::AuditIntent { .. }
            | Self::Transaction { .. }
            | Self::AppliedLookup { .. } => true,
            Self::Rejected { .. } => false,
        }
    }
}

#[cfg(test)]
#[path = "event_action_error_tests.rs"]
mod tests;
