// SPDX-License-Identifier: Apache-2.0

//! Re-keying a segment that holds no record.
//!
//! A segment is named by its first LSN, so a roll that starts at the LSN the
//! active segment already starts at would land on the same file. A segment with
//! no record has nothing to seal. [`reset_empty_segment`] empties its file in
//! place, then opens a writer on it under the new key ring.

use std::fs::OpenOptions;
use std::path::Path;

use crate::crypto::KeyRing;
use crate::error::{Result, WalError};
use crate::writer::{WalWriter, WalWriterConfig};

/// Truncate the record-free segment at `path`, then replace `active` with a
/// writer on it that starts at `first_lsn` under `ring`.
///
/// The caller guarantees no record was appended to the segment. A failure after
/// the truncation leaves a zero-length segment, the state of a segment that was
/// never written, which a restart reopens as an empty segment.
pub(crate) fn reset_empty_segment(
    active: &mut WalWriter,
    path: &Path,
    config: &WalWriterConfig,
    first_lsn: u64,
    ring: KeyRing,
) -> Result<()> {
    let file = OpenOptions::new()
        .write(true)
        .open(path)
        .map_err(WalError::Io)?;
    file.set_len(0).map_err(WalError::Io)?;
    file.sync_all().map_err(WalError::Io)?;
    drop(file);
    let mut writer = WalWriter::open_with_start_lsn(path, config.clone(), first_lsn)?;
    writer.set_encryption_ring(ring)?;
    active.seal()?;
    *active = writer;
    Ok(())
}
