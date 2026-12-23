// SPDX-License-Identifier: BUSL-1.1

//! In-transaction staging for graph-edge writes issued through the
//! `GRAPH ... EDGE` DSL.
//!
//! The `GRAPH INSERT EDGE` / `GRAPH DELETE EDGE` handlers dispatch a single
//! `GraphOp::EdgePut` / `EdgeDelete` directly to the Data Plane in autocommit.
//! Inside an explicit `BEGIN..COMMIT` block that direct dispatch will apply
//! the write DURABLY at statement time, so an in-transaction `MATCH` / `GRAPH
//! NEIGHBORS` will not observe it as staged (breaking read-your-own-writes)
//! and a ROLLBACK cannot undo it. These helpers instead route the write
//! through the protocol-neutral staging gate
//! ([`route_in_tx_write`]),
//! exactly like every other in-transaction point write: the Data Plane stages
//! the edge into the per-transaction `GraphTxnOverlay` (merged by Neighbors /
//! Hop for RYOW), the plan is buffered for COMMIT's durable replay, and
//! ROLLBACK drops the overlay.
//!
//! A SINGLE-HOME edge (both endpoints on one vShard) stages
//! once into `vsrc`. A cross-shard (dual-home) edge is reachable from BOTH
//! endpoints, and each core merges only its OWN overlay on a read, so
//! [`stage_edge_dual_home`] stages the same edge into both the `vsrc` and `vdst`
//! overlays — read-your-own-writes works from either endpoint, and the touched
//! vShard set records both homes so ROLLBACK tears down both.

use crate::bridge::envelope::PhysicalPlan;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::pgwire::types::error_to_sqlstate;
use crate::control::server::shared::session::DmlTxnCtx;
use crate::control::server::shared::session::staging_gate::{
    InTxnRoute, StagingGateError, route_in_tx_write,
};
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TraceId, VShardId};
use nodedb_physical::physical_plan::GraphOp;
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

use super::super::super::result::DdlError;
use super::edge::EdgeHomes;
use super::support::ddl_err;

/// Stage a graph-edge write into the active transaction's overlay on EVERY
/// vShard the edge homes to.
///
/// A single-home edge (both endpoints on one vShard) stages
/// once, into `vsrc`. A cross-shard (dual-home) edge is reachable from BOTH
/// endpoints, and each Data-Plane core merges only its OWN transaction overlay
/// on a read — so a reverse/IN traversal that scatters to `from_key(dst)` will
/// never observe an edge staged only on `vsrc`. The dual-home case therefore
/// stages the SAME `GraphOp` into both the `vsrc` and `vdst` overlays, giving
/// read-your-own-writes from either endpoint. Each stage buffers its task, so
/// the session's touched-vShard set records both homes and ROLLBACK fans
/// `DropTxnOverlay` to both; COMMIT routes the buffered 2-vShard set through the
/// existing cross-shard commit path.
///
/// Caller invariant: the session is `InBlock`.
///
/// Returns the affected count the DSL caller renders in its command tag. A
/// dual-home edge stages the identical op into both endpoint overlays, so the
/// count is read from the `vsrc` home only — the canonical owner of logical
/// edge cardinality (mirrors `owns_logical_edge_stats` in the Data Plane).
pub(super) async fn stage_edge_dual_home(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    homes: EdgeHomes,
    op: GraphOp,
    txn_ctx: &DmlTxnCtx<'_>,
) -> Result<u64, DdlError> {
    let EdgeHomes {
        vsrc,
        vdst,
        single_home,
    } = homes;

    if single_home {
        return stage_edge_write_in_txn(
            state,
            identity,
            database_id,
            vsrc,
            PhysicalPlan::Graph(op),
            txn_ctx,
        )
        .await;
    }

    // Dual-home: stage the same edge into both endpoint overlays.
    let affected = stage_edge_write_in_txn(
        state,
        identity,
        database_id,
        vsrc,
        PhysicalPlan::Graph(op.clone()),
        txn_ctx,
    )
    .await?;
    stage_edge_write_in_txn(
        state,
        identity,
        database_id,
        vdst,
        PhysicalPlan::Graph(op),
        txn_ctx,
    )
    .await?;
    Ok(affected)
}

/// Stage a graph-edge write (`GraphOp::EdgePut` / `EdgeDelete`) into the active
/// transaction's overlay on ONE `vshard` through the neutral staging gate.
///
/// Caller invariant: the session is `InBlock` and `plan` is a stageable
/// `GraphOp` write. Returns the staged write's affected count once staged +
/// buffered; a staging rejection or dispatch failure maps to a [`DdlError`].
pub(super) async fn stage_edge_write_in_txn(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    vshard: VShardId,
    plan: PhysicalPlan,
    txn_ctx: &DmlTxnCtx<'_>,
) -> Result<u64, DdlError> {
    let task = PhysicalTask {
        tenant_id: identity.tenant_id,
        vshard_id: vshard,
        database_id,
        plan,
        post_set_op: PostSetOp::None,
        txn_id: None,
    };

    // An edge write can be the block's first statement, and it is not planned.
    // Every later read of the block reads at the snapshot this takes.
    txn_ctx
        .txn_snapshot(state)
        .await
        .map_err(|e| DdlError::from_error(&e))?;

    let routed = route_in_tx_write(
        state,
        identity,
        txn_ctx.sessions,
        txn_ctx.session_id,
        task,
        |staged| {
            crate::control::server::dispatch_utils::dispatch_to_data_plane_with_txn(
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
    .await;

    match routed {
        Ok(InTxnRoute::Staged(outcome)) => Ok(outcome.affected as u64),
        // Edge writes are stageable (`is_stageable_write`), so inside a
        // transaction block the gate returns `Staged`. Any other route means
        // the caller's `InBlock` check and the gate disagree. A report of zero
        // rows drops the write silently, so the statement fails instead.
        Ok(InTxnRoute::Read(_) | InTxnRoute::Autocommit(_) | InTxnRoute::Buffered) => {
            Err(DdlError::internal(
                "a graph edge write reached the transaction staging gate and was not staged",
            ))
        }
        Err(StagingGateError::Dispatch(e)) => {
            let (_, sqlstate, message) = error_to_sqlstate(&e);
            Err(ddl_err(sqlstate, message))
        }
        Err(StagingGateError::Rejected { code }) => Err(
            crate::control::server::shared::ddl::neutral::refusal::refusal_to_ddl(code.as_ref()),
        ),
    }
}
