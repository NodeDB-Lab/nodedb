// SPDX-License-Identifier: BUSL-1.1

//! The archived bound on WAL truncation. Truncation never deletes a segment
//! the archive does not hold.

use nodedb_wal::segment::SegmentMeta;

use crate::wal::WalManager;
use crate::wal::archiver::{ArchiveCursor, WalArchiver};

/// Bound that truncates nothing: no WAL segment precedes LSN 0.
const NO_TRUNCATION_BOUND: u64 = 0;

/// The LSN truncation must not pass.
///
/// `truncate_before(lsn)` deletes a segment when its successor starts at or
/// below `lsn`. A bound equal to the lowest unarchived segment's `first_lsn`
/// therefore keeps that segment and everything after it.
///
/// - `None` segments: the WAL directory was unlistable. Unknown is never
///   permissive, so nothing is truncated.
/// - `None` cursor: the archive listing has not succeeded yet. Every local
///   segment counts as unarchived.
fn archived_truncation_bound(
    segments: Option<&[SegmentMeta]>,
    cursor: Option<&ArchiveCursor>,
    checkpoint_lsn: u64,
) -> u64 {
    let Some(segments) = segments else {
        return NO_TRUNCATION_BOUND;
    };
    let lowest_unarchived = match cursor {
        Some(cursor) => cursor.lowest_unarchived(segments),
        None => segments.first().map(|seg| seg.first_lsn),
    };
    lowest_unarchived.map_or(checkpoint_lsn, |lsn| lsn.min(checkpoint_lsn))
}

/// The truncation bound after an archive pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ArchivedBound {
    /// The LSN truncation must not pass.
    pub lsn: u64,
    /// An unarchived sealed segment, or an unknown archive state, holds
    /// truncation below the checkpoint. A bound at the active segment is not
    /// held: the active segment is never deleted.
    pub held: bool,
}

/// Run an archive pass, then return the bound the upcoming truncation must
/// not pass.
///
/// A segment the archive did not accept holds truncation back at that
/// segment. The local WAL then grows until archival recovers. A full disk is
/// loud and recoverable. An archive hole is silent and permanent.
pub(crate) async fn archive_then_bound(
    archiver: &mut WalArchiver,
    wal: &WalManager,
    checkpoint_lsn: u64,
) -> ArchivedBound {
    let snapshot = archiver.tick(wal).await;
    let lsn = archived_truncation_bound(
        snapshot.as_ref().map(|s| s.segments.as_slice()),
        archiver.cursor(),
        checkpoint_lsn,
    );
    let active = snapshot.as_ref().map(|s| s.active_first_lsn);
    ArchivedBound {
        lsn,
        held: lsn < checkpoint_lsn && Some(lsn) != active,
    }
}

#[cfg(test)]
#[path = "checkpoint_archival_tests.rs"]
mod tests;
