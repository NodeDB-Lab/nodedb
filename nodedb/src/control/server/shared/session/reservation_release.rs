// SPDX-License-Identifier: BUSL-1.1

//! Read-reservation release and abort teardown for graceful transaction exits.

use nodedb_cluster::calvin::types::ReleaseReason;

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::state::SharedState;

use super::connection::SessionId;
use super::outcome::TxnDataPlane;
use super::store::SessionStore;

/// Drain and release every read reservation this session holds, routing one
/// sequenced `ReleaseReservation` per distinct vShard. Best-effort: a failed
/// release is swallowed by `release_reservation` (lease GC backstops). Call on
/// every graceful txn exit BEFORE the session state is cleared.
pub(super) async fn release_session_reservations(
    state: &SharedState,
    sessions: &SessionStore,
    session_id: SessionId,
    reason: ReleaseReason,
) {
    let (owner, vshards) = sessions.take_reservations(session_id);
    let Some(owner) = owner else { return };
    for vshard in vshards {
        let _ = crate::control::planner::calvin::reservation::release_reservation(
            state, owner, vshard, reason,
        )
        .await;
    }
}

/// Full abort-path rollback cleanup for COMMIT failures: delegates to
/// [`super::lifecycle::run_rollback`] so DP overlays drop, buffered `NOTIFY`
/// messages discard, buffered DDL restores, GAP_FREE reservations roll back
/// with sequence-log audit, pending shard reads clear, and non-HOLD cursors
/// close uniformly.
pub(super) async fn release_and_rollback(
    state: &SharedState,
    sessions: &SessionStore,
    session_id: SessionId,
    identity: &AuthenticatedIdentity,
    dp: &impl TxnDataPlane,
) {
    if let Err(error) =
        super::lifecycle::run_rollback(sessions, session_id, identity, state, dp).await
    {
        tracing::warn!(%error, "abort rollback cleanup failed during commit");
    }
}
