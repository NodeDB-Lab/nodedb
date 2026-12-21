// SPDX-License-Identifier: BUSL-1.1

//! The Data-Plane verdict for each CRDT engine error.
//!
//! A client request causes most CRDT errors: a malformed delta, a version
//! that no longer exists, a write that names an absent document. Each one
//! keeps a client class here. Only server faults and broken invariants
//! answer `Internal`, which a client sees as `XX000`.

use nodedb_crdt::CrdtError;

use super::error_code::ErrorCode;

/// Exhaustive, so a new CRDT error picks its own class rather than
/// defaulting to `Internal`.
impl From<&CrdtError> for ErrorCode {
    fn from(e: &CrdtError) -> Self {
        match e {
            CrdtError::ConstraintViolation {
                constraint,
                collection,
                detail,
            } => Self::RejectedConstraint {
                constraint: constraint.clone(),
                detail: format!("{detail} (collection `{collection}`)"),
            },
            // Delta or snapshot bytes the client sent are malformed, past a
            // limit, or of a shape no collection holds. Class `22`.
            client @ (CrdtError::ImportTooLarge { .. }
            | CrdtError::ImportMalformed { .. }
            | CrdtError::ImportInvalidOperationRange
            | CrdtError::ImportOperationLimitExceeded { .. }
            | CrdtError::PreviewDeltaTooLarge { .. }
            | CrdtError::PreviewMalformed { .. }
            | CrdtError::PreviewInvalidOperationRange
            | CrdtError::PreviewOperationLimitExceeded { .. }
            | CrdtError::PreviewWriteSetLimitExceeded { .. }
            | CrdtError::PreviewTargetMismatch { .. }
            | CrdtError::PreviewPostImageTooLarge { .. }
            | CrdtError::NonMapRootContainer { .. }
            | CrdtError::NonMapRowValue { .. }
            | CrdtError::TypedValueMalformed { .. }
            | CrdtError::BlockListPathUnresolved { .. }
            | CrdtError::BlockListIndexOutOfBounds { .. }) => Self::DataException {
                detail: client.to_string(),
            },
            // A value of the wrong kind for the field or path it targets.
            // `42804`.
            client @ (CrdtError::ScalarFieldShadowsContainer { .. }
            | CrdtError::BlockListNotMovable { .. }) => Self::DatatypeMismatch {
                detail: client.to_string(),
            },
            CrdtError::RowAbsentAtVersion { collection, row_id } => Self::UndefinedObject {
                object: format!(
                    "document \"{row_id}\" in collection \"{collection}\" at the target version"
                ),
            },
            CrdtError::BlockListRowAbsent { collection, row_id } => Self::UndefinedObject {
                object: format!("document \"{row_id}\" in collection \"{collection}\""),
            },
            CrdtError::UnknownCollection(collection) => Self::UndefinedObject {
                object: format!("collection \"{collection}\""),
            },
            client @ CrdtError::VersionBeforeCompactionBoundary { .. } => {
                Self::ObjectNotInPrerequisiteState {
                    object: "CRDT version".into(),
                    detail: client.to_string(),
                }
            }
            // Nothing applied. The same bytes succeed once the missing
            // causal history arrives, or once the dead-letter or deferred
            // queue drains.
            retry @ (CrdtError::ImportPendingDependencies
            | CrdtError::PreviewPendingDependencies
            | CrdtError::DlqFull { .. }
            | CrdtError::DeferredQueueFull { .. }) => Self::RetryableRefusal {
                reason: retry.to_string(),
            },
            denied @ (CrdtError::AuthExpired { .. } | CrdtError::InvalidSignature { .. }) => {
                Self::RejectedAuthz {
                    resource: denied.to_string(),
                }
            }
            // A replayed sequence number fails the same way every time.
            replay @ CrdtError::ReplayDetected { .. } => Self::RejectedPrevalidation {
                reason: replay.to_string(),
            },
            // Server faults: a Loro failure, a pending transaction on the
            // authoritative document, or an apply this node could not run.
            fault @ (CrdtError::DeltaApplyFailed(_)
            | CrdtError::SourceTransactionPending { .. }
            | CrdtError::PreviewSourceTransactionPending { .. }
            | CrdtError::Loro(_)) => Self::Internal {
                detail: fault.to_string(),
            },
        }
    }
}

#[cfg(test)]
#[path = "crdt_error_code_tests.rs"]
mod tests;
