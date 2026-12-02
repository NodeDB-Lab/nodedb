// SPDX-License-Identifier: Apache-2.0

//! End marker of an array catch-up.

use serde::{Deserialize, Serialize};

/// Array catch-up complete (server → client, 0x9A).
///
/// Origin sends it after the last frame of a catch-up that an
/// `ArrayCatchupRequest` or Origin lag recovery started. It goes on the same
/// ordered channel as the catch-up's snapshot and op frames. Every frame of
/// the catch-up arrived before it.
///
/// `through_hlc_bytes` is the HLC Origin streamed through. It is the highest
/// op HLC the catch-up sent. When the catch-up sent no op, it is Origin's
/// current HLC. Every op Origin held at or below it went out, so the client
/// can move its catch-up mark to it.
///
/// `request_id` echoes `Some(id)` from the `ArrayCatchupRequest` that started
/// the catch-up, or `None` when Origin initiated lag recovery.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct ArrayCatchupCompleteMsg {
    /// Name of the array the catch-up covered.
    pub array: String,
    /// HLC the catch-up streamed through (18-byte layout).
    pub through_hlc_bytes: [u8; 18],
    /// Client request ID for `ArrayCatchupRequest` replies, or `None` for
    /// Origin-initiated lag recovery.
    pub request_id: Option<u64>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sync::wire::{SyncFrame, SyncMessageType};

    #[test]
    fn complete_roundtrips_through_a_frame() {
        let mut through_hlc_bytes = [0u8; 18];
        through_hlc_bytes[0] = 7;
        through_hlc_bytes[17] = 3;
        for request_id in [Some(42), None] {
            let msg = ArrayCatchupCompleteMsg {
                array: "feed".into(),
                through_hlc_bytes,
                request_id,
            };
            let frame = SyncFrame::new_msgpack(SyncMessageType::ArrayCatchupComplete, &msg)
                .expect("encode catch-up complete");
            let bytes = frame.to_bytes();
            assert_eq!(bytes[1], 0x9A);
            let decoded: ArrayCatchupCompleteMsg = SyncFrame::from_bytes(&bytes)
                .expect("decode frame")
                .decode_body()
                .expect("decode catch-up complete");
            assert_eq!(decoded, msg);
        }
    }
}
