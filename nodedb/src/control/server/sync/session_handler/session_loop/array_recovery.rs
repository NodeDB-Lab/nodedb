// SPDX-License-Identifier: BUSL-1.1

//! In-session recovery of the arrays the session's full array channel
//! refused frames of.
//!
//! The recovery starts only once the channel is drained, so every frame
//! queued before the refusal went out first. Each refused array then gets a
//! catch-up from its cursor, which ends with `ArrayCatchupComplete`. Each
//! catch-up is a snapshot read on the session's behalf: it draws from the
//! session's snapshot bucket and the wake's resync budget, and it counts as a
//! drop-caused resync toward the slow-consumer limit.
//!
//! A session that refused frames of more arrays than the channel records
//! cannot name every refused array, so it closes as a slow consumer. Its
//! client reconnects and catches up from its handshake.

use tokio_tungstenite::WebSocketStream;
use tracing::{info, warn};

use nodedb_types::sync::wire::array::{ArrayAdvisoryKind, ArrayAdvisoryRefusedMsg};
use nodedb_types::sync::wire::{SyncFrame, SyncMessageType};

use crate::control::array_sync::lag_recovery::catchup_server;
use crate::control::array_sync::outbound::MAX_LAGGED_ARRAYS;
use crate::control::array_sync::reject::reason_for_engine_error;
use crate::control::array_sync::{
    ArrayLagRecovery, ArrayRecovery, ArrayServerScope, LagCollection,
};
use crate::control::server::sync::session::SyncSession;
use crate::control::state::SharedState;

use super::channels::SessionChannels;
use super::resync::{ResyncCause, Step, admit, close_slow_consumer, record_resync};
use super::send::send_frame;

type Ws = WebSocketStream<tokio::net::TcpStream>;

/// Collect the refused arrays once the channel is drained, then run their
/// catch-ups within the wake's budget.
pub(super) async fn recover_arrays(
    ws: &mut Ws,
    session: &mut SyncSession,
    channels: &mut SessionChannels,
    state: &SharedState,
    budget: &mut usize,
) -> Step {
    if !channels.array_delivery_registered {
        return Step::Done;
    }
    let Some(tenant_id) = session
        .identity
        .as_ref()
        .map(|identity| identity.tenant_id.as_u64())
    else {
        return Step::Done;
    };
    let scope = ArrayServerScope::new(session.database_id(), tenant_id);
    let session_id = session.session_id.clone();

    if channels.array_delivery.is_empty() {
        let collector = ArrayLagRecovery::new(
            &state.array_delivery,
            &state.array_subscriber_cursors,
            scope,
        );
        match collector.collect(&session_id) {
            LagCollection::Clear => {}
            LagCollection::Recover(found) => {
                for recovery in found {
                    owe(&mut channels.array_recoveries, recovery);
                }
            }
            LagCollection::Overflowed => {
                warn!(
                    session = %session_id,
                    limit = MAX_LAGGED_ARRAYS,
                    "sync: closing a slow consumer; its array channel refused frames of too many arrays"
                );
                return close_slow_consumer(ws, session).await;
            }
        }
        if channels.array_recoveries.len() > MAX_LAGGED_ARRAYS {
            warn!(
                session = %session_id,
                limit = MAX_LAGGED_ARRAYS,
                "sync: closing a slow consumer; it owes catch-ups of too many arrays"
            );
            return close_slow_consumer(ws, session).await;
        }
    }

    let server = catchup_server(state, scope);
    while !channels.array_recoveries.is_empty() {
        // A refused frame lags the channel again. No catch-up frame queues
        // until it drains, and the next drain collects the refused arrays.
        if state.array_delivery.is_lagged(&session_id) {
            return Step::Done;
        }
        if let Err(retry_at) = admit(session, budget) {
            return Step::Deferred(retry_at);
        }
        let recovery = channels.array_recoveries.swap_remove(0);
        if let Err(error) = recovery.serve(&server, &session_id) {
            warn!(
                session = %session_id,
                array = %recovery.array,
                %error,
                "sync: in-session array catch-up refused"
            );
            if !send_refusal(ws, session, &recovery, &error).await {
                return Step::Close;
            }
        } else {
            info!(
                session = %session_id,
                array = %recovery.array,
                from_hlc = ?recovery.from_hlc,
                "sync: array caught up after its channel refused frames"
            );
        }
        match record_resync(ws, session, channels, ResyncCause::Drop).await {
            Step::Done => {}
            other => return other,
        }
    }
    Step::Done
}

/// Owe a catch-up of `recovery`. An array owed already keeps the lower start
/// HLC, so its catch-up covers both refusals.
fn owe(owed: &mut Vec<ArrayRecovery>, recovery: ArrayRecovery) {
    match owed.iter_mut().find(|held| held.array == recovery.array) {
        Some(held) => held.from_hlc = held.from_hlc.min(recovery.from_hlc),
        None => owed.push(recovery),
    }
}

/// Tell the client its in-session catch-up of an array was refused. The
/// refusal is the one an `ArrayCatchupRequest` of the same array draws, so
/// the client acts on its class.
async fn send_refusal(
    ws: &mut Ws,
    session: &SyncSession,
    recovery: &ArrayRecovery,
    error: &crate::Error,
) -> bool {
    let refusal = ArrayAdvisoryRefusedMsg {
        array: recovery.array.clone(),
        request: ArrayAdvisoryKind::CatchupRequest,
        reason: reason_for_engine_error(error),
        detail: format!("in-session catch-up: {error}"),
        request_id: None,
    };
    match SyncFrame::try_encode(SyncMessageType::ArrayAdvisoryRefused, &refusal) {
        Some(frame) => send_frame(ws, session, &frame).await,
        None => true,
    }
}

#[cfg(test)]
mod tests {
    use nodedb_array::sync::hlc::Hlc;
    use nodedb_array::sync::replica_id::ReplicaId;

    use super::*;

    fn recovery(array: &str, ms: u64) -> ArrayRecovery {
        ArrayRecovery {
            array: array.into(),
            from_hlc: Hlc::new(ms, 0, ReplicaId::new(1)).expect("valid HLC"),
        }
    }

    #[test]
    fn an_array_owed_twice_starts_at_the_lower_hlc() {
        let mut owed = Vec::new();
        owe(&mut owed, recovery("a", 50));
        owe(&mut owed, recovery("a", 20));
        owe(&mut owed, recovery("a", 80));
        owe(&mut owed, recovery("b", 10));
        assert_eq!(owed, vec![recovery("a", 20), recovery("b", 10)]);
    }
}
