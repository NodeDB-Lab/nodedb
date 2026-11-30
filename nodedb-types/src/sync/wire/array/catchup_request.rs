// SPDX-License-Identifier: Apache-2.0

//! Array catchup request wire message.

use serde::{Deserialize, Serialize};

/// Array catchup request message (client → server, 0x97).
///
/// Sent by a Lite peer to ask Origin for a snapshot covering all ops since
/// `from_hlc_bytes`. Use `Hlc::ZERO.to_bytes()` (all zeros) for "all history"
/// (e.g. first connect). Also sent after receiving
/// `ArrayRejectReason::ArrayUnknown` or when the Lite GC horizon is behind
/// Origin's retention floor.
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
pub struct ArrayCatchupRequestMsg {
    /// Name of the array to catch up on.
    pub array: String,
    /// Start HLC (18-byte layout). Origin will send all ops with HLC ≥ this value.
    /// Use all-zero bytes (`[0u8; 18]`) to request full history from the beginning.
    pub from_hlc_bytes: [u8; 18],
    /// Client-assigned request identifier echoed on `ArrayCatchupComplete`
    /// and `ArrayAdvisoryRefused`.
    pub request_id: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sync::wire::{SyncFrame, SyncMessageType};

    #[test]
    fn roundtrip_via_msgpack() {
        let msg = ArrayCatchupRequestMsg {
            array: "feed".to_string(),
            from_hlc_bytes: [0u8; 18],
            request_id: 42,
        };
        let encoded = zerompk::to_msgpack_vec(&msg).expect("encode");
        let decoded: ArrayCatchupRequestMsg = zerompk::from_msgpack(&encoded).expect("decode");
        assert_eq!(msg, decoded);

        let frame = SyncFrame::new_msgpack(SyncMessageType::ArrayCatchupRequest, &msg)
            .expect("encode frame");
        let bytes = frame.to_bytes();
        assert_eq!(bytes[1], 0x97);
        let decoded_frame: ArrayCatchupRequestMsg = SyncFrame::from_bytes(&bytes)
            .expect("decode frame")
            .decode_body()
            .expect("decode body");
        assert_eq!(decoded_frame, msg);
    }
}
