// SPDX-License-Identifier: BUSL-1.1

//! `ShapeSnapshotReject` answers the session loop sends itself: refusals
//! that come before shape dispatch runs.

use tokio_tungstenite::WebSocketStream;

use nodedb_types::sync::wire::{
    ResyncRequestMsg, ShapeSnapshotRefusal, ShapeSnapshotRejectMsg, ShapeSubscribeMsg,
};

use crate::control::server::sync::inbound_body::decode_inbound;
use crate::control::server::sync::session::SyncSession;
use crate::control::server::sync::wire::{SyncFrame, SyncMessageType};

use super::channels::Flow;

type Ws = WebSocketStream<tokio::net::TcpStream>;

/// The shape ID a `ShapeSubscribe` or `ResyncRequest` frame names. Empty when
/// the body does not decode, or the frame is neither.
pub(super) fn requested_shape_id(session_id: &str, frame: &SyncFrame) -> String {
    match frame.msg_type {
        SyncMessageType::ShapeSubscribe => decode_inbound::<ShapeSubscribeMsg>(session_id, frame)
            .map(|msg| msg.shape.shape_id)
            .unwrap_or_default(),
        SyncMessageType::ResyncRequest => decode_inbound::<ResyncRequestMsg>(session_id, frame)
            .map(|msg| msg.shape_id)
            .unwrap_or_default(),
        _ => String::new(),
    }
}

/// Send a `ShapeSnapshotReject` for `shape_id`.
pub(super) async fn send_shape_reject(
    ws: &mut Ws,
    session: &SyncSession,
    shape_id: String,
    refusal: ShapeSnapshotRefusal,
    detail: String,
) -> Flow {
    let reject = ShapeSnapshotRejectMsg::new(shape_id, refusal, detail);
    match SyncFrame::try_encode(SyncMessageType::ShapeSnapshotReject, &reject) {
        Some(frame) => Flow::from_send(super::send::send_frame(ws, session, &frame).await),
        None => Flow::Continue,
    }
}
