// SPDX-License-Identifier: BUSL-1.1

//! Advisory acknowledgement and catch-up handlers for array sync.
//!
//! A refused advisory request draws an `ArrayAdvisoryRefused` reply. It
//! names no local op, so it never touches the client's push window.

use std::sync::Arc;

use nodedb_array::sync::hlc::Hlc;
use nodedb_types::sync::wire::array::{
    ArrayAckMsg, ArrayAdvisoryKind, ArrayAdvisoryRefusedMsg, ArrayCatchupRequestMsg,
    ArrayRejectReason,
};
use tracing::warn;

use super::catchup::OriginCatchupServer;
use super::inbound::{InboundOutcome, OriginArrayInbound};
use super::reject::reason_for_engine_error;

impl OriginArrayInbound {
    /// Record a peer ack for GC frontier tracking.
    ///
    /// Forwards the ack into the `ArrayAckRegistry` on `SharedState` so the
    /// GC task can compute the min-ack frontier for each array.
    pub fn handle_ack(&self, msg: &ArrayAckMsg) -> Result<InboundOutcome, ArrayAdvisoryRefusedMsg> {
        let ack_hlc =
            Hlc::try_from_bytes(&msg.ack_hlc_bytes).map_err(|error| ArrayAdvisoryRefusedMsg {
                array: msg.array.clone(),
                request: ArrayAdvisoryKind::Ack,
                reason: ArrayRejectReason::ShapeInvalid,
                detail: format!("invalid ack HLC: {error}"),
                request_id: None,
            })?;
        let _authorization = self
            .authorize_array(
                &msg.array,
                ack_hlc,
                crate::control::security::identity::Permission::Write,
            )
            .map_err(|reject| {
                ArrayAdvisoryRefusedMsg::from_reject(ArrayAdvisoryKind::Ack, None, reject)
            })?;
        let replica_id = nodedb_array::sync::replica_id::ReplicaId::new(msg.replica_id);
        self.shared.array_ack_registry.record_in_database(
            self.database_id(),
            self.tenant_id().as_u64(),
            &msg.array,
            replica_id,
            ack_hlc,
        );
        tracing::debug!(
            array = %msg.array,
            replica_id = msg.replica_id,
            ack_hlc = ?ack_hlc,
            "array_inbound: peer ack recorded"
        );
        Ok(InboundOutcome::AckRecorded)
    }

    /// Handle a catch-up request from a Lite peer.
    ///
    /// Delegates to [`OriginCatchupServer`] which selects the op-stream or
    /// snapshot delivery path and enqueues outbound frames. A denial, an
    /// unknown array, and a serve error each draw a typed refusal.
    pub fn handle_catchup_request(
        &self,
        msg: &ArrayCatchupRequestMsg,
        session_id: &str,
    ) -> Result<InboundOutcome, ArrayAdvisoryRefusedMsg> {
        let refuse = |reason: ArrayRejectReason, detail: String| ArrayAdvisoryRefusedMsg {
            array: msg.array.clone(),
            request: ArrayAdvisoryKind::CatchupRequest,
            reason,
            detail,
            request_id: Some(msg.request_id),
        };
        let from_hlc = Hlc::try_from_bytes(&msg.from_hlc_bytes).map_err(|error| {
            refuse(
                ArrayRejectReason::ShapeInvalid,
                format!("invalid from_hlc: {error}"),
            )
        })?;
        let _authorization = self
            .authorize_array(
                &msg.array,
                from_hlc,
                crate::control::security::identity::Permission::Read,
            )
            .map_err(|reject| {
                ArrayAdvisoryRefusedMsg::from_reject(
                    ArrayAdvisoryKind::CatchupRequest,
                    Some(msg.request_id),
                    reject,
                )
            })?;
        if self
            .schemas
            .schema_hlc_in_database(self.database_id(), self.tenant_id().as_u64(), &msg.array)
            .is_none()
        {
            return Err(refuse(
                ArrayRejectReason::ArrayUnknown,
                format!("array '{}' not known to this replica", msg.array),
            ));
        }
        let server = OriginCatchupServer::new(
            crate::control::array_sync::ArrayServerScope::new(
                self.database_id(),
                self.tenant_id().as_u64(),
            ),
            Arc::clone(&self.shared.array_sync_op_log),
            Arc::clone(&self.schemas),
            Arc::clone(&self.shared.array_snapshot_store),
            Arc::clone(&self.shared.array_delivery),
            Arc::clone(&self.shared.array_subscriber_cursors),
            Arc::clone(&self.shared.array_ack_registry),
        );

        if let Err(error) = server.serve(msg, session_id) {
            warn!(
                session = %session_id,
                array = %msg.array,
                error = %error,
                "array_inbound: catchup server error"
            );
            return Err(refuse(
                reason_for_engine_error(&error),
                format!("catch-up serve: {error}"),
            ));
        }

        Ok(InboundOutcome::CatchupRequested)
    }
}

#[cfg(test)]
#[path = "inbound_advisory_tests.rs"]
mod tests;
