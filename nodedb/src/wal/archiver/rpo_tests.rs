use super::*;

fn seg_file(dir: &std::path::Path, first_lsn: u64, bytes: usize) -> SegmentMeta {
    let path = nodedb_wal::segment::segment_path(dir, first_lsn);
    std::fs::write(&path, vec![0u8; bytes]).unwrap();
    SegmentMeta {
        path,
        first_lsn,
        file_size: bytes as u64,
    }
}

#[test]
fn gap_counts_unarchived_segments_including_the_active_one() {
    let dir = tempfile::tempdir().unwrap();
    let segments = [
        seg_file(dir.path(), 1, 10),
        seg_file(dir.path(), 20, 7),
        seg_file(dir.path(), 40, 3),
    ];
    let mut cursor = ArchiveCursor::default();
    cursor.mark_archived(1);
    let now = SystemTime::now() + Duration::from_secs(60);
    let gap = rpo_gap(&segments, &cursor, now);
    assert_eq!(gap.unarchived_bytes, 10);
    assert!(gap.age >= Duration::from_secs(59), "{:?}", gap.age);
}

#[test]
fn fully_archived_sealed_set_leaves_only_the_active_segment() {
    let dir = tempfile::tempdir().unwrap();
    let segments = [seg_file(dir.path(), 1, 10), seg_file(dir.path(), 20, 4)];
    let mut cursor = ArchiveCursor::default();
    cursor.mark_archived(1);
    let gap = rpo_gap(&segments, &cursor, SystemTime::now());
    assert_eq!(gap.unarchived_bytes, 4);
}
