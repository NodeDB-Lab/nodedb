use std::path::Path;

use nodedb_wal::segment::{discover_segments, segment_path, truncate_segments};

use super::*;

fn seg(first_lsn: u64) -> SegmentMeta {
    SegmentMeta {
        path: segment_path(Path::new("/nonexistent"), first_lsn),
        first_lsn,
        file_size: 1,
    }
}

fn archived(lsns: &[u64]) -> ArchiveCursor {
    let mut cursor = ArchiveCursor::default();
    for lsn in lsns {
        cursor.mark_archived(*lsn);
    }
    cursor
}

/// With every sealed segment archived, the active segment is the bound.
/// It is never deleted anyway, so the checkpoint alone decides.
#[test]
fn fully_archived_sealed_set_bounds_at_the_active_segment() {
    let segments = [seg(10), seg(20), seg(30)];
    let cursor = archived(&[10, 20]);
    assert_eq!(
        archived_truncation_bound(Some(&segments), Some(&cursor), 900),
        30
    );
}

/// An unarchived middle segment keeps itself and every later one.
#[test]
fn unarchived_middle_segment_bounds_truncation_at_that_segment() {
    let segments = [seg(10), seg(20), seg(30)];
    let cursor = archived(&[10, 30]);
    assert_eq!(
        archived_truncation_bound(Some(&segments), Some(&cursor), 900),
        20
    );
}

/// A checkpoint below the archived bound stays the binding floor.
#[test]
fn checkpoint_below_the_archived_bound_wins() {
    let segments = [seg(10), seg(20), seg(30)];
    let cursor = archived(&[10, 20]);
    assert_eq!(
        archived_truncation_bound(Some(&segments), Some(&cursor), 15),
        15
    );
}

/// Before the archive listing succeeds, the lowest local segment is the
/// bound, so nothing is deleted.
#[test]
fn unrecovered_archiver_truncates_nothing() {
    let segments = [seg(10), seg(20), seg(30)];
    assert_eq!(archived_truncation_bound(Some(&segments), None, 900), 10);
}

/// An unlistable WAL directory hides which segments exist.
#[test]
fn list_segments_failure_truncates_nothing() {
    assert_eq!(archived_truncation_bound(None, None, 900), 0);
}

/// The bound applied to a real WAL directory: the checkpoint allows
/// deleting every sealed segment, but the unarchived one survives, and so
/// does everything after it.
#[test]
fn held_archive_bound_stops_truncation() {
    let dir = tempfile::tempdir().unwrap();
    for lsn in [10u64, 20, 30, 40] {
        std::fs::write(segment_path(dir.path(), lsn), b"segment").unwrap();
    }
    let segments = discover_segments(dir.path()).unwrap();
    let cursor = archived(&[10]);

    let bound = archived_truncation_bound(Some(&segments), Some(&cursor), 1_000);
    assert_eq!(bound, 20);
    let result = truncate_segments(dir.path(), bound, 40).unwrap();
    assert_eq!(result.segments_deleted, 1);

    let left: Vec<u64> = discover_segments(dir.path())
        .unwrap()
        .iter()
        .map(|s| s.first_lsn)
        .collect();
    assert_eq!(left, vec![20, 30, 40]);
}
