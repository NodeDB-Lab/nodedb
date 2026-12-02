// SPDX-License-Identifier: BUSL-1.1

//! Decode of an inbound sync frame body.
//!
//! Every server-side consumer of a client frame decodes through
//! [`decode_inbound`]. An undecodable body is then logged and recorded once,
//! at the site that detects it. The caller decides the answer: a typed
//! refusal, a session close, or no reply.

use tracing::warn;

use super::wire::SyncFrame;

/// Decode `frame`'s body, or log and record why it does not decode.
///
/// `None` means the body is undecodable. The log and the report never carry
/// the body bytes, because they hold row data.
pub(crate) fn decode_inbound<T: zerompk::FromMessagePackOwned>(
    session_id: &str,
    frame: &SyncFrame,
) -> Option<T> {
    match frame.try_decode_body::<T>() {
        Ok(msg) => Some(msg),
        Err(error) => {
            warn!(
                session = %session_id,
                msg_type = ?frame.msg_type,
                body_len = frame.body.len(),
                error = %error,
                "sync: inbound frame body did not decode"
            );
            crate::diag::sync_frame_body_undecodable(
                session_id,
                frame.msg_type,
                frame.body.len(),
                &error,
            );
            None
        }
    }
}
