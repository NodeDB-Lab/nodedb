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
