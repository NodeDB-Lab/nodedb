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
