// SPDX-License-Identifier: Apache-2.0

//! Why a byte buffer does not decode as a [`super::SyncFrame`].

/// A frame header or body check that a received buffer failed.
///
/// The variants follow the order in which `SyncFrame::try_from_bytes` checks
/// the buffer. The first failed check names the error.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FrameDecodeError {
    /// The buffer is shorter than the frame header.
    #[error("sync frame too short: {len} bytes, header needs 10")]
    TooShort { len: usize },
    /// The version byte is not the format version this build speaks.
    #[error("sync frame version unsupported: {version}")]
    UnsupportedVersion { version: u8 },
    /// The message type byte names no message this build knows.
    #[error("sync frame message type unknown: 0x{byte:02x}")]
    UnknownMessageType { byte: u8 },
    /// The buffer holds fewer body bytes than the header declares.
    #[error("sync frame length mismatch: header declares {declared} body bytes, {actual} present")]
    LengthMismatch { declared: usize, actual: usize },
    /// The CRC32C of the body differs from the header checksum.
    #[error("sync frame checksum mismatch: header {expected:#010x}, body {actual:#010x}")]
    ChecksumMismatch { expected: u32, actual: u32 },
}
