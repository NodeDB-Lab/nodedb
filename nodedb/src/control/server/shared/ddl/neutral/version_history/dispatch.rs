// SPDX-License-Identifier: BUSL-1.1

//! The authorized Data-Plane door for version-history reads.
//!
//! `SELECT … AT VERSION` and `SELECT DIFF(…)` are user SQL that returns stored
//! document content — a historical merged state, and the oplog deltas a state
//! was built from. Both once reached storage through `dispatch_system`, the
//! door reserved for work the server starts on its own schedule, which performs
//! no authorization because there is no user behind it. There is a user behind
//! these, so they mint a capability instead: the plan that reaches storage is
//! the plan authorization approved.

use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

use crate::bridge::envelope::PhysicalPlan;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::clone_write::{
    CloneCheckedOutcome, InterceptAndAuthorizeParams, intercept_and_authorize,
};
use crate::control::server::shared::ddl::sync_dispatch::dispatch_authorized;
use crate::control::server::shared::response_payload::payload_or_typed_error;
use crate::control::server::shared::session::StatementDeadline;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::super::result::DdlError;

/// Authorize `plan` for `identity` and dispatch it to the Data Plane.
///
/// The capability is minted by `intercept_and_authorize`, which clone-checks
/// before it authorizes (`authorize_task_set` resolves the plan's own
/// collection requirements, exactly as the planner-driven read path does) and
/// is consumed by the dispatch, so no plan other than the authorized one can
/// reach storage. This is a READ door, so the clone-read hook it inherits is
/// what keeps a history read against a `Shadowed` clone from answering out of
/// the target alone, which holds post-clone writes only.
pub(super) async fn dispatch_authorized_read(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    collection: &str,
    plan: PhysicalPlan,
) -> Result<Vec<u8>, DdlError> {
    let task = PhysicalTask {
        tenant_id: identity.tenant_id,
        database_id,
        vshard_id: nodedb_types::CollectionKey::from_bare(database_id, collection).vshard(),
        plan,
        post_set_op: PostSetOp::None,
        txn_id: None,
    };
    let audit =
        crate::control::security::audit::ArcAuditEmitter(std::sync::Arc::clone(&state.audit));
    let outcome = intercept_and_authorize(InterceptAndAuthorizeParams {
        state,
        task,
        identity,
        tenant_id: identity.tenant_id,
        permissions: &state.permissions,
        roles: &state.roles,
        emitter: &audit,
    })
    .await
    .map_err(gate_error)?;

    let deadline = StatementDeadline::of_statement(state);
    match outcome {
        // The clone-read hook merged the target with its source and produced the
        // answer itself; the payload is flattened the same way the Data Plane's
        // own response is, so the two are indistinguishable to the caller.
        CloneCheckedOutcome::Handled(response) => {
            payload_or_typed_error(response).map_err(|e| DdlError::from_error(&e))
        }
        CloneCheckedOutcome::Proceed(checked) => {
            // No session reaches this handler: the read takes the strong
            // default (see `DmlTxnCtx::linearizable_reads`).
            let linearizable = true;
            dispatch_authorized(state, checked, collection, deadline, linearizable)
                .await
                .map_err(|e| DdlError::from_error_in_context("dispatch", &e))
        }
    }
}

/// Render a gate failure as a `DdlError`.
///
/// An authorization denial keeps the `42501` it had when this door called
/// `authorize_task_set` directly — the gate wraps the same `AuthorizationError`
/// into [`crate::Error::RejectedAuthz`], so the client-visible SQLSTATE stays
/// the same with clone interception running ahead of it. Everything else the gate
/// can raise (a clone read shape with no sound rewrite, a catalog read failure)
/// keeps the SQLSTATE, code and details the SQLSTATE table gives it, with the
/// read named before its message.
fn gate_error(error: crate::Error) -> DdlError {
    match error {
        crate::Error::RejectedAuthz { resource, .. } => {
            DdlError::new("42501", format!("permission denied: {resource}"))
        }
        other => DdlError::from_error_in_context("version-history read", &other),
    }
}

#[cfg(test)]
#[path = "dispatch_tests.rs"]
mod tests;
