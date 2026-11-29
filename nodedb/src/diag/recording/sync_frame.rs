// SPDX-License-Identifier: BUSL-1.1

//! Capture sites for inbound sync frames.

use faultbox::{Capture, EventKind, error_chain_of};
use nodedb_types::sync::wire::{FrameDecodeError, SyncMessageType};

use crate::diag::context;

/// Report an inbound sync frame whose body does not decode. Called only from
/// the one helper every server-side frame consumer decodes through.
pub fn sync_frame_body_undecodable(
    session_id: &str,
    msg_type: SyncMessageType,
    body_len: usize,
    error: &zerompk::Error,
) {
    let error_text = error.to_string();
    let ctx = context::SyncFrameBodyUndecodable {
        session_id,
        msg_type,
        body_len,
        error: &error_text,
    };
    let _ = Capture::new(
        EventKind::Error,
        "sync: an inbound frame body did not decode as its message type",
    )
    .error_chain(error_chain_of(error))
    .domain(&ctx)
    .emit();
}

/// Report an inbound WebSocket message that does not decode as a sync frame.
/// Called only from the session loop, which then skips the frame or closes.
pub fn sync_frame_undecodable(
    session_id: &str,
    data_len: usize,
    error: &FrameDecodeError,
    closed: bool,
) {
    let ctx = context::SyncFrameUndecodable {
        session_id,
        data_len,
        error,
        closed,
    };
    let _ = Capture::new(
        EventKind::Error,
        "sync: an inbound message did not decode as a sync frame",
    )
    .error_chain(error_chain_of(error))
    .domain(&ctx)
    .emit();
}
