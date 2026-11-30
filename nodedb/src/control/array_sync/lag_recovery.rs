// SPDX-License-Identifier: BUSL-1.1

//! In-session recovery of the arrays a session's full delivery channel
//! refused frames of.
//!
//! A refused frame leaves its array's cursor behind it, and a lagged channel
//! refuses every later frame, so no cursor moves while the session is lagged.
//! [`ArrayLagRecovery::collect`] reads each refused array's cursor in that
//! state, then releases the arrays. A catch-up from each read cursor then
//! sends every refused op again and ends with `ArrayCatchupComplete`.
//!
//! A frame queued after the release can go out before the catch-up's ops.
//! Array ops merge by HLC and apply dedups by HLC, so the order and the
//! repeats change no cell.

use std::sync::Arc;

use nodedb_array::sync::hlc::Hlc;

use crate::control::state::SharedState;

use super::catchup::OriginCatchupServer;
use super::outbound::{ArrayDeliveryRegistry, LaggedArrays, SubscriberMap};
use super::scope::ArrayServerScope;

/// One refused array and the HLC its catch-up starts at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArrayRecovery {
    /// The bare array name.
    pub array: String,
    /// The array's cursor while the session was lagged. `Hlc::ZERO` when the
    /// session held no cursor for the array.
    pub from_hlc: Hlc,
}

impl ArrayRecovery {
    /// Serve this Origin-initiated recovery catch-up without a client request
    /// identifier, so its completion frame carries `request_id: None`.
    pub fn serve(&self, server: &OriginCatchupServer, session_id: &str) -> crate::Result<()> {
        server.serve_recovery(&self.array, self.from_hlc, session_id)
    }
}

/// What [`ArrayLagRecovery::collect`] found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LagCollection {
    /// The channel refused no frame.
    Clear,
    /// Catch-ups to run. The arrays are released.
    Recover(Vec<ArrayRecovery>),
    /// The channel refused frames of more arrays than it records. No
    /// in-session recovery is complete, so the session closes.
    Overflowed,
}

/// Collects the refused arrays of one session's delivery channel.
pub struct ArrayLagRecovery<'a> {
    delivery: &'a ArrayDeliveryRegistry,
    cursors: &'a SubscriberMap,
    scope: ArrayServerScope,
}

impl<'a> ArrayLagRecovery<'a> {
    /// A collector for sessions of `scope`.
    pub fn new(
        delivery: &'a ArrayDeliveryRegistry,
        cursors: &'a SubscriberMap,
        scope: ArrayServerScope,
    ) -> Self {
        Self {
            delivery,
            cursors,
            scope,
        }
    }

    /// Read each refused array's cursor, then release the arrays.
    ///
    /// The caller runs this only once the session drained its channel, so
    /// every frame queued before the refusal went out first.
    pub fn collect(&self, session_id: &str) -> LagCollection {
        let arrays = match self.delivery.lagged_arrays(session_id) {
            LaggedArrays::Clear => return LagCollection::Clear,
            LaggedArrays::Overflowed => return LagCollection::Overflowed,
            LaggedArrays::Arrays(arrays) => arrays,
        };
        // The cursors are read before the release: until then no frame is
        // queued, so no cursor moves past a refused frame.
        let recoveries = arrays
            .iter()
            .map(|array| ArrayRecovery {
                array: array.clone(),
                from_hlc: self
                    .cursors
                    .get_in_database(
                        session_id,
                        self.scope.database_id,
                        self.scope.tenant_id,
                        array,
                    )
                    .map_or(Hlc::ZERO, |cursor| cursor.last_pushed_hlc),
            })
            .collect();
        self.delivery.release_lagged(session_id, &arrays);
        LagCollection::Recover(recoveries)
    }
}

/// The catch-up server of `scope`, built from the shared array sync state.
pub fn catchup_server(shared: &SharedState, scope: ArrayServerScope) -> OriginCatchupServer {
    OriginCatchupServer::new(
        scope,
        Arc::clone(&shared.array_sync_op_log),
        Arc::clone(&shared.array_sync_schemas),
        Arc::clone(&shared.array_snapshot_store),
        Arc::clone(&shared.array_delivery),
        Arc::clone(&shared.array_subscriber_cursors),
        Arc::clone(&shared.array_ack_registry),
    )
}
