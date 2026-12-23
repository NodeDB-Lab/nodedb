// SPDX-License-Identifier: BUSL-1.1

//! One autocommit write of a client that plans no SQL statement, run in an
//! implicit transaction.
//!
//! A RESP command and a KV function send one write. A write whose collection
//! has a subquery `CHECK` stages: its stage carries the subquery's values,
//! and COMMIT refuses it when they changed. A COMMIT that aborts on such a
//! conflict runs the write again on a new snapshot, until the statement
//! deadline.

use nodedb_physical::physical_task::PhysicalTask;

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::dispatch_utils::dispatch_to_data_plane_with_txn;
use crate::control::server::shared::session::conn_scope::scoped_system_txn;
use crate::control::server::shared::session::staging_gate::{
    InTxnRoute, StagingGateError, route_in_tx_write,
};
use crate::control::state::SharedState;
use crate::control::trigger::statement_txn::{
    ImplicitAttempt, ImplicitRetry, begin_implicit, finish_implicit,
};
use crate::types::TraceId;

/// Commit `task` in an implicit transaction for `identity` and return the
/// payload its stage answered.
///
/// `task` is authorized and carries its row policies. The caller holds its
/// descriptor lease until this returns. The write fires no trigger body, as
/// the direct route of the same client fires none.
pub(crate) async fn commit_single_write(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    task: &PhysicalTask,
) -> Result<Vec<u8>, StagingGateError> {
    let mut pacing = ImplicitRetry::new(state, true);
    loop {
        match scoped_system_txn(attempt(state, identity, task)).await {
            ImplicitAttempt::Committed(payload) => return Ok(payload),
            ImplicitAttempt::Failed(error) => return Err(error),
            ImplicitAttempt::Conflict(conflict) => {
                if !pacing.pause().await {
                    return Err(StagingGateError::Dispatch(crate::Error::from(conflict)));
                }
            }
        }
    }
}

async fn attempt(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    task: &PhysicalTask,
) -> ImplicitAttempt<Vec<u8>, StagingGateError> {
    let txn = match begin_implicit(state, identity) {
        Ok(txn) => txn,
        Err(error) => return ImplicitAttempt::Failed(StagingGateError::Dispatch(error)),
    };
    let staged = async {
        let ctx = txn.txn_ctx().map_err(StagingGateError::Dispatch)?;
        ctx.txn_snapshot(state)
            .await
            .map_err(StagingGateError::Dispatch)?;
        let routed = route_in_tx_write(
            state,
            identity,
            ctx.sessions,
            ctx.session_id,
            task.clone(),
            |staged| {
                dispatch_to_data_plane_with_txn(
                    state,
                    staged.tenant_id,
                    staged.database_id,
                    staged.vshard_id,
                    staged.plan,
                    TraceId::ZERO,
                    staged.txn_id,
                )
            },
        )
        .await?;
        match routed {
            InTxnRoute::Staged(outcome) => Ok(outcome.payload),
            InTxnRoute::Buffered | InTxnRoute::Read(_) | InTxnRoute::Autocommit(_) => {
                Err(StagingGateError::Dispatch(crate::Error::Internal {
                    detail: format!(
                        "a write to '{}' did not stage into its implicit transaction",
                        task.plan.collection().unwrap_or_default()
                    ),
                }))
            }
        }
    }
    .await;
    finish_implicit(txn, staged, StagingGateError::Dispatch).await
}
