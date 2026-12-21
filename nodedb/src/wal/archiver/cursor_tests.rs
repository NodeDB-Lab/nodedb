use std::path::PathBuf;

use super::*;

fn seg(first_lsn: u64, file_size: u64) -> SegmentMeta {
    SegmentMeta {
        path: PathBuf::from(nodedb_wal::segment::segment_filename(first_lsn)),
        first_lsn,
        file_size,
    }
}

#[test]
fn active_segment_is_never_pending() {
    let segments = [seg(1, 10), seg(20, 10), seg(40, 10)];
    let cursor = ArchiveCursor::default();
    let pending: Vec<u64> = cursor
        .pending(&segments, 40)
        .iter()
        .map(|s| s.first_lsn)
        .collect();
    assert_eq!(pending, vec![1, 20]);
}

/// A roll that failed at the seal leaves a newer file beside the segment
/// still being written. Only the writer's active LSN decides sealing.
#[test]
fn an_orphan_file_above_the_active_segment_does_not_seal_it() {
    let segments = [seg(1, 10), seg(20, 10), seg(40, 0)];
    let sealed: Vec<u64> = sealed_segments(&segments, 20)
        .iter()
        .map(|s| s.first_lsn)
        .collect();
    assert_eq!(sealed, vec![1]);
}

fn remote(size: u64, crcs: &[u32]) -> RemoteSegment {
    RemoteSegment {
        size: Some(size),
        crc32c: crcs.to_vec(),
    }
}

#[test]
fn recover_counts_only_same_size_objects() {
    let segments = [seg(1, 10), seg(20, 10), seg(40, 10)];
    let remote = HashMap::from([(1, remote(10, &[7])), (20, remote(9, &[8]))]);
    let local = HashMap::from([(1, 7), (20, 8)]);
    let cursor = ArchiveCursor::recover(sealed_segments(&segments, 40), &remote, &local);
    assert!(cursor.is_archived(1));
    assert!(!cursor.is_archived(20), "a size mismatch is a stale object");
    assert_eq!(cursor.lowest_unarchived(&segments), Some(20));
}

#[test]
fn a_size_equal_object_with_different_content_is_not_archived() {
    let segments = [seg(1, 10), seg(20, 10)];
    let remote = HashMap::from([(1, remote(10, &[0xaaaa]))]);
    let local = HashMap::from([(1, 0xbbbb)]);
    let cursor = ArchiveCursor::recover(sealed_segments(&segments, 20), &remote, &local);
    assert!(!cursor.is_archived(1));
    assert_eq!(cursor.stale_markers(1), &[0xaaaa]);
}

#[test]
fn an_archived_segment_records_its_non_matching_markers_for_the_sweep() {
    let segments = [seg(1, 10), seg(20, 10)];
    let remote = HashMap::from([(1, remote(10, &[0xaaaa, 0xbbbb]))]);
    let local = HashMap::from([(1, 0xbbbb)]);
    let mut cursor = ArchiveCursor::recover(sealed_segments(&segments, 20), &remote, &local);
    assert!(cursor.is_archived(1));
    assert_eq!(cursor.sweep_markers(), vec![(1, vec![0xaaaa])]);
    cursor.retain_local(&[seg(20, 10)]);
    assert_eq!(
        cursor.sweep_markers().len(),
        1,
        "truncation dropped a sweep"
    );
    cursor.mark_swept(1);
    assert!(cursor.sweep_markers().is_empty());
}

#[test]
fn mark_archived_forgets_stale_markers() {
    let segments = [seg(1, 10), seg(20, 10)];
    let remote = HashMap::from([(1, remote(10, &[0xaaaa]))]);
    let local = HashMap::from([(1, 0xbbbb)]);
    let mut cursor = ArchiveCursor::recover(sealed_segments(&segments, 20), &remote, &local);
    cursor.mark_archived(1);
    assert!(cursor.stale_markers(1).is_empty());
}

#[test]
fn an_object_without_a_checksum_marker_is_not_archived() {
    let segments = [seg(1, 10), seg(20, 10)];
    let remote = HashMap::from([(1, remote(10, &[]))]);
    let local = HashMap::from([(1, 5)]);
    let cursor = ArchiveCursor::recover(sealed_segments(&segments, 20), &remote, &local);
    assert!(!cursor.is_archived(1));
}

#[test]
fn a_gap_below_an_archived_segment_is_still_pending() {
    let segments = [seg(1, 10), seg(20, 10), seg(40, 10), seg(60, 10)];
    let remote = HashMap::from([(20, remote(10, &[3]))]);
    let local = HashMap::from([(20, 3)]);
    let cursor = ArchiveCursor::recover(sealed_segments(&segments, 60), &remote, &local);
    let pending: Vec<u64> = cursor
        .pending(&segments, 60)
        .iter()
        .map(|s| s.first_lsn)
        .collect();
    assert_eq!(pending, vec![1, 40]);
    assert_eq!(cursor.lowest_unarchived(&segments), Some(1));
}

#[test]
fn retain_local_drops_truncated_segments() {
    let mut cursor = ArchiveCursor::default();
    cursor.mark_archived(1);
    cursor.mark_archived(20);
    cursor.retain_local(&[seg(20, 10), seg(40, 10)]);
    assert!(!cursor.is_archived(1));
    assert!(cursor.is_archived(20));
}
