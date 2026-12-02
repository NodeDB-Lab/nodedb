// SPDX-License-Identifier: BUSL-1.1

//! The session outcome of an inbound WebSocket message that is not a frame.

use tracing::warn;

use crate::control::server::sync::wire::FrameDecodeError;

use super::channels::Flow;

/// Whether the session survives a message that fails `error`'s check.
///
/// An unknown message type can come from a peer that speaks a newer protocol,
/// so the loop skips that frame. Every other failure means the client's byte
/// stream cannot be trusted, so the loop closes.
pub(super) fn undecodable_frame_flow(error: &FrameDecodeError) -> Flow {
    match error {
        FrameDecodeError::UnknownMessageType { .. } => Flow::Continue,
        FrameDecodeError::TooShort { .. }
        | FrameDecodeError::UnsupportedVersion { .. }
        | FrameDecodeError::LengthMismatch { .. }
        | FrameDecodeError::ChecksumMismatch { .. } => Flow::Break,
    }
}

/// Log and record a message that does not decode as a frame, then return the
/// session outcome. The log and the report never carry the message bytes.
pub(super) fn reject_undecodable_frame(
    session_id: &str,
    data_len: usize,
    error: &FrameDecodeError,
) -> Flow {
    let flow = undecodable_frame_flow(error);
    let closed = flow == Flow::Break;
    warn!(
        session = %session_id,
        data_len,
        error = %error,
        closed,
        "sync: inbound message did not decode as a sync frame"
    );
    crate::diag::sync_frame_undecodable(session_id, data_len, error, closed);
    flow
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_an_unknown_message_type_keeps_the_session() {
        assert_eq!(
            undecodable_frame_flow(&FrameDecodeError::UnknownMessageType { byte: 0x9A }),
            Flow::Continue
        );
        for error in [
            FrameDecodeError::TooShort { len: 3 },
            FrameDecodeError::UnsupportedVersion { version: 9 },
            FrameDecodeError::LengthMismatch {
                declared: 8,
                actual: 2,
            },
            FrameDecodeError::ChecksumMismatch {
                expected: 1,
                actual: 2,
            },
        ] {
            assert_eq!(undecodable_frame_flow(&error), Flow::Break, "{error:?}");
        }
    }

    #[test]
    fn reject_returns_the_mapped_outcome() {
        assert_eq!(
            reject_undecodable_frame(
                "s1",
                14,
                &FrameDecodeError::ChecksumMismatch {
                    expected: 1,
                    actual: 2,
                },
            ),
            Flow::Break
        );
        assert_eq!(
            reject_undecodable_frame(
                "s1",
                14,
                &FrameDecodeError::UnknownMessageType { byte: 0x9A },
            ),
            Flow::Continue
        );
    }
}
