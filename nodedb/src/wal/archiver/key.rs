// SPDX-License-Identifier: BUSL-1.1

//! Object-store keys for archived WAL segments.
//!
//! Every node life owns the directory `{prefix}wal/{node_id}/{incarnation}/`.
//! Nodes that share one bucket and prefix never write the same key, and a node
//! whose data directory was wiped never matches its earlier objects.
//!
//! Each segment object `wal-{first:020}.seg` has a zero-byte checksum marker
//! `wal-{first:020}.seg.{crc32c:08x}.crc` beside it. A listing alone then
//! yields both the size and the checksum of every archived segment.

use nodedb_wal::segment::{parse_segment_filename, segment_filename};

/// Suffix of a checksum marker.
const CHECKSUM_SUFFIX: &str = ".crc";

/// The directory holding every archived segment of one node life, ending in `/`.
pub fn wal_archive_node_prefix(prefix: &str, node_id: u64, incarnation: &str) -> String {
    format!("{prefix}wal/{node_id}/{incarnation}/")
}

/// The object key of the segment that starts at `first_lsn`.
pub fn wal_archive_segment_key(
    prefix: &str,
    node_id: u64,
    incarnation: &str,
    first_lsn: u64,
) -> String {
    format!(
        "{}{}",
        wal_archive_node_prefix(prefix, node_id, incarnation),
        segment_filename(first_lsn)
    )
}

/// The key of the checksum marker for the segment at `first_lsn`.
pub fn wal_archive_checksum_key(
    prefix: &str,
    node_id: u64,
    incarnation: &str,
    first_lsn: u64,
    crc32c: u32,
) -> String {
    format!(
        "{}.{crc32c:08x}{CHECKSUM_SUFFIX}",
        wal_archive_segment_key(prefix, node_id, incarnation, first_lsn)
    )
}

/// One object in a node's archive directory, by its last key component.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArchivedObject {
    /// A segment object.
    Segment { first_lsn: u64 },
    /// The checksum marker of a segment object.
    Checksum { first_lsn: u64, crc32c: u32 },
}

/// Classify an archive object by its filename. Anything else is `None`.
pub fn parse_wal_archive_filename(filename: &str) -> Option<ArchivedObject> {
    if let Some(first_lsn) = parse_segment_filename(filename) {
        return Some(ArchivedObject::Segment { first_lsn });
    }
    let marker = filename.strip_suffix(CHECKSUM_SUFFIX)?;
    let (segment, crc_hex) = marker.rsplit_once('.')?;
    if crc_hex.len() != 8 {
        return None;
    }
    let crc32c = u32::from_str_radix(crc_hex, 16).ok()?;
    let first_lsn = parse_segment_filename(segment)?;
    Some(ArchivedObject::Checksum { first_lsn, crc32c })
}

#[cfg(test)]
#[path = "key_tests.rs"]
mod tests;
