// SPDX-License-Identifier: BUSL-1.1

//! Forensic payloads for inbound sync-frame capture sites.

use faultbox::DomainContext;
use faultbox::serde_json::{Value, json};
use nodedb_types::sync::wire::{FrameDecodeError, SyncMessageType};

/// A sync client sent a frame whose body does not decode as its message type.
pub(in crate::diag) struct SyncFrameBodyUndecodable<'a> {
    pub session_id: &'a str,
    pub msg_type: SyncMessageType,
    /// Body length in bytes. The body holds row data, so the report never carries it.
    pub body_len: usize,
    pub error: &'a str,
}

impl DomainContext for SyncFrameBodyUndecodable<'_> {
    fn domain_kind(&self) -> &'static str {
        "nodedb.sync_frame_body_undecodable"
    }

    fn grouping_key(&self) -> String {
        // The message type names the encoder that disagrees with Origin.
        // Session, length and error text are the occurrence.
        format!("msg_type={:?}", self.msg_type)
    }

    fn to_json(&self) -> Value {
        json!({
            "session_id": self.session_id,
            "msg_type": format!("{:?}", self.msg_type),
            "msg_type_byte": self.msg_type as u8,
            "body_len": self.body_len,
            "error": self.error,
            "effect": "Origin applied nothing from the frame. It answers a typed refusal where \
                       the message type has one, else it closes the session or ignores the frame",
            "operator_action": "compare the client's wire encoding of 'msg_type' with Origin's. \
                                A version skew between Lite and Origin is the usual cause",
        })
    }
}

/// A sync client sent a WebSocket message that does not decode as a frame.
pub(in crate::diag) struct SyncFrameUndecodable<'a> {
    pub session_id: &'a str,
    /// Message length in bytes. The message holds row data, so the report never carries it.
    pub data_len: usize,
    pub error: &'a FrameDecodeError,
    /// Whether the session closed on the error, or skipped the frame.
    pub closed: bool,
}

/// The variant name of a frame decode error, free of per-occurrence values.
fn frame_error_kind(error: &FrameDecodeError) -> &'static str {
    match error {
        FrameDecodeError::TooShort { .. } => "too_short",
        FrameDecodeError::UnsupportedVersion { .. } => "unsupported_version",
        FrameDecodeError::UnknownMessageType { .. } => "unknown_message_type",
        FrameDecodeError::LengthMismatch { .. } => "length_mismatch",
        FrameDecodeError::ChecksumMismatch { .. } => "checksum_mismatch",
    }
}

impl DomainContext for SyncFrameUndecodable<'_> {
    fn domain_kind(&self) -> &'static str {
        "nodedb.sync_frame_undecodable"
    }

    fn grouping_key(&self) -> String {
        // The failed check names the cause. Session, length, version byte,
        // type byte and checksums are the occurrence.
        format!("error={}", frame_error_kind(self.error))
    }

    fn to_json(&self) -> Value {
        json!({
            "session_id": self.session_id,
            "data_len": self.data_len,
            "error_kind": frame_error_kind(self.error),
            "error": self.error.to_string(),
            "session_closed": self.closed,
            "effect": "Origin applied nothing from the message. An unknown message type is \
                       skipped. Every other failed check closes the session, because the \
                       client's byte stream cannot be trusted",
            "operator_action": "an unknown message type or version means the client speaks a \
                                newer protocol than Origin. A length or checksum error means \
                                the client or a proxy between them corrupts frames",
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frame_grouping_keeps_only_the_failed_check() {
        let first_error = FrameDecodeError::ChecksumMismatch {
            expected: 1,
            actual: 2,
        };
        let second_error = FrameDecodeError::ChecksumMismatch {
            expected: 7,
            actual: 9,
        };
        let first = SyncFrameUndecodable {
            session_id: "s1",
            data_len: 14,
            error: &first_error,
            closed: true,
        };
        let second = SyncFrameUndecodable {
            session_id: "s2",
            data_len: 4096,
            error: &second_error,
            closed: true,
        };
        assert_eq!(first.grouping_key(), second.grouping_key());
        assert_eq!(first.grouping_key(), "error=checksum_mismatch");

        let unknown_error = FrameDecodeError::UnknownMessageType { byte: 0x9A };
        let unknown = SyncFrameUndecodable {
            session_id: "s1",
            data_len: 14,
            error: &unknown_error,
            closed: false,
        };
        assert_ne!(first.grouping_key(), unknown.grouping_key());
    }

    #[test]
    fn grouping_ignores_the_occurrence() {
        let first = SyncFrameBodyUndecodable {
            session_id: "s1",
            msg_type: SyncMessageType::DeltaPush,
            body_len: 1,
            error: "Invalid marker: 193",
        };
        let second = SyncFrameBodyUndecodable {
            session_id: "s2",
            msg_type: SyncMessageType::DeltaPush,
            body_len: 4096,
            error: "Key 'collection' not found",
        };
        assert_eq!(first.grouping_key(), second.grouping_key());
    }

    #[test]
    fn grouping_separates_message_types() {
        let delta = SyncFrameBodyUndecodable {
            session_id: "s1",
            msg_type: SyncMessageType::DeltaPush,
            body_len: 1,
            error: "Invalid marker: 193",
        };
        let schema = SyncFrameBodyUndecodable {
            session_id: "s1",
            msg_type: SyncMessageType::CollectionSchema,
            body_len: 1,
            error: "Invalid marker: 193",
        };
        assert_ne!(delta.grouping_key(), schema.grouping_key());
    }
}
