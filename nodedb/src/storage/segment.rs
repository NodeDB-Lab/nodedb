// SPDX-License-Identifier: BUSL-1.1

use std::io::{Read, Write};
use std::path::Path;

use nodedb_wal::crypto::{
    SEGMENT_ENVELOPE_MAX_PLAINTEXT_BYTES, decrypt_segment_envelope, encrypt_segment_envelope,
};

use crate::types::Lsn;

/// Magic bytes identifying a NodeDB segment file.
const SEGMENT_MAGIC: [u8; 4] = *b"SYNS";

/// Segment format version. A footer stamped with any other version is refused.
const FORMAT_VERSION: u16 = 1;

/// Domain-specific magic for storage-segment AEAD envelopes.
///
/// This is intentionally distinct from every engine's segment magic so an
/// authenticated payload cannot be replayed into another envelope consumer.
const STORAGE_SEGMENT_ENVELOPE_MAGIC: [u8; 4] = *b"SSEG";

/// Footer size in bytes: magic(4) + version(2) + created_by(32) + checksum(4) + min_lsn(8) + max_lsn(8) = 58.
const FOOTER_SIZE: usize = 58;

/// Segment file footer.
///
/// All persistent files embed this footer for crash-safe validation.
/// Footer is written at the end of the file; readers seek to `file_len - FOOTER_SIZE`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentFooter {
    /// Format version. Always `FORMAT_VERSION`, checked on read.
    pub format_version: u16,
    /// Identifier of the process/node that created this segment.
    pub created_by: [u8; 32],
    /// CRC32C checksum of the segment data (excluding footer).
    pub checksum: u32,
    /// Minimum LSN of records in this segment.
    pub min_lsn: Lsn,
    /// Maximum LSN of records in this segment.
    pub max_lsn: Lsn,
}

impl SegmentFooter {
    /// Create a new footer for a segment.
    pub fn new(created_by: &str, checksum: u32, min_lsn: Lsn, max_lsn: Lsn) -> Self {
        let mut cb = [0u8; 32];
        let bytes = created_by.as_bytes();
        let len = bytes.len().min(32);
        cb[..len].copy_from_slice(&bytes[..len]);

        Self {
            format_version: FORMAT_VERSION,
            created_by: cb,
            checksum,
            min_lsn,
            max_lsn,
        }
    }

    /// Serialize the footer to bytes.
    pub fn to_bytes(&self) -> [u8; FOOTER_SIZE] {
        let mut buf = [0u8; FOOTER_SIZE];
        buf[0..4].copy_from_slice(&SEGMENT_MAGIC);
        buf[4..6].copy_from_slice(&self.format_version.to_le_bytes());
        buf[6..38].copy_from_slice(&self.created_by);
        buf[38..42].copy_from_slice(&self.checksum.to_le_bytes());
        buf[42..50].copy_from_slice(&self.min_lsn.as_u64().to_le_bytes());
        buf[50..58].copy_from_slice(&self.max_lsn.as_u64().to_le_bytes());
        buf
    }

    /// Deserialize a footer from bytes.
    pub fn from_bytes(buf: &[u8; FOOTER_SIZE]) -> crate::Result<Self> {
        if buf[0..4] != SEGMENT_MAGIC {
            return Err(crate::Error::SegmentCorrupted {
                detail: "invalid segment magic".into(),
            });
        }

        let format_version = u16::from_le_bytes([buf[4], buf[5]]);
        if format_version != FORMAT_VERSION {
            return Err(crate::Error::SegmentCorrupted {
                detail: format!(
                    "unsupported segment format version {format_version}, expected {FORMAT_VERSION}"
                ),
            });
        }
        let mut created_by = [0u8; 32];
        created_by.copy_from_slice(&buf[6..38]);
        let checksum = u32::from_le_bytes([buf[38], buf[39], buf[40], buf[41]]);
        let min_lsn = Lsn::new(u64::from_le_bytes([
            buf[42], buf[43], buf[44], buf[45], buf[46], buf[47], buf[48], buf[49],
        ]));
        let max_lsn = Lsn::new(u64::from_le_bytes([
            buf[50], buf[51], buf[52], buf[53], buf[54], buf[55], buf[56], buf[57],
        ]));

        Ok(Self {
            format_version,
            created_by,
            checksum,
            min_lsn,
            max_lsn,
        })
    }

    /// Append the footer to an existing segment file, durably.
    ///
    /// `File::flush` is a no-op on `File` — it only drains a userspace buffer,
    /// of which there is none — so it never made the footer survive power loss.
    /// The footer is the marker that makes a segment readable at all, so it
    /// must reach stable storage before this returns.
    pub fn write_to(&self, path: &Path) -> crate::Result<()> {
        let mut file = std::fs::OpenOptions::new().append(true).open(path)?;
        file.write_all(&self.to_bytes())?;
        file.sync_all()?;
        Ok(())
    }

    /// Read the footer from the end of a file.
    pub fn read_from(path: &Path) -> crate::Result<Self> {
        let mut file = std::fs::File::open(path)?;
        let file_len = file.metadata()?.len() as usize;
        if file_len < FOOTER_SIZE {
            return Err(crate::Error::SegmentCorrupted {
                detail: "file too small for segment footer".into(),
            });
        }

        use std::io::Seek;
        file.seek(std::io::SeekFrom::End(-(FOOTER_SIZE as i64)))?;
        let mut buf = [0u8; FOOTER_SIZE];
        file.read_exact(&mut buf)?;

        Self::from_bytes(&buf)
    }

    /// Footer size in bytes.
    pub const fn size() -> usize {
        FOOTER_SIZE
    }
}

/// Write the local segment file `name` inside `dir`, with optional encryption.
///
/// Local plaintext files remain supported only when `key` is absent. Encrypted
/// files are a current authenticated envelope whose plaintext is
/// `[data || footer]`; the footer is never exposed outside the AEAD payload.
///
/// Published through the shared atomic helper: `File::create` + `write_all` +
/// `flush` left the final name pointing at a truncated or partial segment
/// across a crash, and `flush` on a `File` provides no durability at all. The
/// helper also rejects a `name` that is not one plain path component.
pub fn write_encrypted_segment(
    dir: &Path,
    name: &str,
    data: &[u8],
    footer: &SegmentFooter,
    key: Option<&nodedb_wal::crypto::WalEncryptionKey>,
) -> crate::Result<()> {
    let bytes = match key {
        Some(key) => encrypt_untrusted_segment_bytes(data, footer, key)?,
        None => plaintext_segment_bytes(data, footer)?,
    };
    nodedb_wal::segment::atomic_write_fsync(dir, name, &bytes).map_err(|e| crate::Error::Storage {
        engine: "segment".into(),
        detail: format!("publish segment {}: {e}", dir.join(name).display()),
    })
}

/// Encrypt a segment for an untrusted or object-store boundary.
///
/// The key is deliberately non-optional: plaintext objects and legacy epoch
/// envelopes are not valid interchange formats.
pub fn encrypt_untrusted_segment_bytes(
    data: &[u8],
    footer: &SegmentFooter,
    key: &nodedb_wal::crypto::WalEncryptionKey,
) -> crate::Result<Vec<u8>> {
    let plaintext = plaintext_segment_bytes(data, footer)?;
    encrypt_segment_envelope(key, &STORAGE_SEGMENT_ENVELOPE_MAGIC, &plaintext).map_err(|error| {
        crate::Error::Storage {
            engine: "segment".into(),
            detail: format!("segment envelope encryption failed: {error}"),
        }
    })
}

/// Decrypt an untrusted or object-store segment envelope.
pub fn decrypt_untrusted_segment_bytes(
    raw: &[u8],
    key: &nodedb_wal::crypto::WalEncryptionKey,
) -> crate::Result<Vec<u8>> {
    let plaintext =
        decrypt_segment_envelope(key, &STORAGE_SEGMENT_ENVELOPE_MAGIC, raw).map_err(|error| {
            crate::Error::SegmentCorrupted {
                detail: format!("invalid authenticated segment envelope: {error}"),
            }
        })?;
    split_plaintext_segment(&plaintext).map(|(data, _)| data.to_vec())
}

fn plaintext_segment_bytes(data: &[u8], footer: &SegmentFooter) -> crate::Result<Vec<u8>> {
    let plaintext_len =
        data.len()
            .checked_add(FOOTER_SIZE)
            .ok_or_else(|| crate::Error::SegmentCorrupted {
                detail: "segment plaintext length overflow".into(),
            })?;
    if plaintext_len > SEGMENT_ENVELOPE_MAX_PLAINTEXT_BYTES {
        return Err(crate::Error::SegmentCorrupted {
            detail: "segment plaintext exceeds authenticated-envelope limit".into(),
        });
    }
    let mut plaintext = Vec::with_capacity(plaintext_len);
    plaintext.extend_from_slice(data);
    plaintext.extend_from_slice(&footer.to_bytes());
    Ok(plaintext)
}

fn split_plaintext_segment(plaintext: &[u8]) -> crate::Result<(&[u8], SegmentFooter)> {
    let footer_start =
        plaintext
            .len()
            .checked_sub(FOOTER_SIZE)
            .ok_or_else(|| crate::Error::SegmentCorrupted {
                detail: "authenticated segment plaintext is too small for footer".into(),
            })?;
    let footer_bytes: [u8; FOOTER_SIZE] =
        plaintext[footer_start..]
            .try_into()
            .map_err(|_| crate::Error::SegmentCorrupted {
                detail: "authenticated segment footer is truncated".into(),
            })?;
    let footer = SegmentFooter::from_bytes(&footer_bytes)?;
    Ok((&plaintext[..footer_start], footer))
}

/// Read a local segment file's data portion.
///
/// A key requires a current authenticated envelope. With no key, this retains
/// the local-only plaintext `[data || footer]` behavior.
pub fn read_encrypted_segment(
    path: &Path,
    key: Option<&nodedb_wal::crypto::WalEncryptionKey>,
) -> crate::Result<Vec<u8>> {
    let raw = std::fs::read(path)?;
    match key {
        Some(key) => decrypt_untrusted_segment_bytes(&raw, key),
        None => split_plaintext_segment(&raw).map(|(data, _)| data.to_vec()),
    }
}

#[cfg(test)]
#[path = "segment_tests.rs"]
mod tests;
