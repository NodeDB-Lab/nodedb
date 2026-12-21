use std::path::Path;

use super::*;
use crate::storage::cold::ColdStorageConfig;
use crate::wal::archiver::key::{wal_archive_checksum_key, wal_archive_segment_key};

fn cold_at(dir: &Path) -> Arc<ColdStorage> {
    let config = ColdStorageConfig {
        local_dir: Some(dir.to_path_buf()),
        ..Default::default()
    };
    Arc::new(ColdStorage::new(config).unwrap())
}

fn write_segment(wal_dir: &Path, first_lsn: u64, bytes: &[u8]) -> SegmentMeta {
    let path = nodedb_wal::segment::segment_path(wal_dir, first_lsn);
    std::fs::write(&path, bytes).unwrap();
    SegmentMeta {
        path,
        first_lsn,
        file_size: bytes.len() as u64,
    }
}

fn active(segments: &[SegmentMeta]) -> u64 {
    segments.last().map_or(0, |seg| seg.first_lsn)
}

fn archived_object(
    cold_dir: &Path,
    data_dir: &Path,
    node_id: u64,
    first_lsn: u64,
) -> std::path::PathBuf {
    let incarnation = load_or_mint_incarnation(data_dir).unwrap();
    cold_dir.join(wal_archive_segment_key(
        "data/",
        node_id,
        incarnation.as_str(),
        first_lsn,
    ))
}

fn archiver(node_id: u64, data_dir: &Path, cold: &Arc<ColdStorage>) -> WalArchiver {
    WalArchiver::new(node_id, data_dir.to_path_buf(), Arc::clone(cold), None)
}

async fn pass(archiver: &mut WalArchiver, segments: &[SegmentMeta]) -> ArchivePass {
    archiver.archive_segments(segments, active(segments)).await
}

#[tokio::test]
async fn every_sealed_segment_uploads_and_the_active_one_does_not() {
    let wal_dir = tempfile::tempdir().unwrap();
    let data_dir = tempfile::tempdir().unwrap();
    let cold_dir = tempfile::tempdir().unwrap();
    let cold = cold_at(cold_dir.path());
    let segments = vec![
        write_segment(wal_dir.path(), 1, b"one"),
        write_segment(wal_dir.path(), 20, b"two"),
        write_segment(wal_dir.path(), 40, b"active"),
    ];
    let mut archiver = archiver(5, data_dir.path(), &cold);

    let result = pass(&mut archiver, &segments).await;

    assert_eq!(result.uploaded, 2);
    assert!(!result.failed);
    assert_eq!(result.rpo_gap.unarchived_bytes, 6);
    let object = |lsn| archived_object(cold_dir.path(), data_dir.path(), 5, lsn);
    assert!(object(1).exists());
    assert!(object(20).exists());
    assert!(!object(40).exists());
}

#[tokio::test]
async fn segments_are_never_uploaded_twice_across_a_restart() {
    let wal_dir = tempfile::tempdir().unwrap();
    let data_dir = tempfile::tempdir().unwrap();
    let cold_dir = tempfile::tempdir().unwrap();
    let cold = cold_at(cold_dir.path());
    let mut segments = vec![
        write_segment(wal_dir.path(), 1, b"one"),
        write_segment(wal_dir.path(), 20, b"two"),
        write_segment(wal_dir.path(), 40, b"three"),
    ];

    let mut before = archiver(9, data_dir.path(), &cold);
    assert_eq!(pass(&mut before, &segments).await.uploaded, 2);
    drop(before);

    // The restarted archiver rebuilds its state from the archive alone.
    let mut after = archiver(9, data_dir.path(), &cold);
    let result = pass(&mut after, &segments).await;
    assert_eq!(
        result.uploaded, 0,
        "restart re-uploaded an archived segment"
    );

    // A roll seals segment 40. It uploads exactly once, and nothing else does.
    segments.push(write_segment(wal_dir.path(), 60, b"active"));
    assert_eq!(pass(&mut after, &segments).await.uploaded, 1);
    assert!(archived_object(cold_dir.path(), data_dir.path(), 9, 40).exists());
    assert_eq!(pass(&mut after, &segments).await.uploaded, 0);
}

#[tokio::test]
async fn a_segment_missing_from_the_archive_uploads_after_a_restart() {
    let wal_dir = tempfile::tempdir().unwrap();
    let data_dir = tempfile::tempdir().unwrap();
    let cold_dir = tempfile::tempdir().unwrap();
    let cold = cold_at(cold_dir.path());
    let segments = vec![
        write_segment(wal_dir.path(), 1, b"one"),
        write_segment(wal_dir.path(), 20, b"two"),
        write_segment(wal_dir.path(), 40, b"active"),
    ];
    let mut before = archiver(3, data_dir.path(), &cold);
    pass(&mut before, &segments).await;
    std::fs::remove_file(archived_object(cold_dir.path(), data_dir.path(), 3, 1)).unwrap();

    let mut after = archiver(3, data_dir.path(), &cold);
    assert_eq!(pass(&mut after, &segments).await.uploaded, 1);
    assert!(archived_object(cold_dir.path(), data_dir.path(), 3, 1).exists());
}

/// A size-equal object whose content differs from the local segment is a
/// stale upload: the restarted archiver uploads the segment again.
#[tokio::test]
async fn a_size_equal_object_with_different_content_is_re_uploaded() {
    let wal_dir = tempfile::tempdir().unwrap();
    let data_dir = tempfile::tempdir().unwrap();
    let cold_dir = tempfile::tempdir().unwrap();
    let cold = cold_at(cold_dir.path());
    let mut segments = vec![
        write_segment(wal_dir.path(), 1, b"one"),
        write_segment(wal_dir.path(), 20, b"active"),
    ];
    let mut before = archiver(4, data_dir.path(), &cold);
    assert_eq!(pass(&mut before, &segments).await.uploaded, 1);

    segments[0] = write_segment(wal_dir.path(), 1, b"uno");
    let mut after = archiver(4, data_dir.path(), &cold);
    assert_eq!(pass(&mut after, &segments).await.uploaded, 1);
    let object = archived_object(cold_dir.path(), data_dir.path(), 4, 1);
    assert_eq!(std::fs::read(object).unwrap(), b"uno");

    // The re-upload leaves exactly one marker: the one for "uno".
    let marker = |crc| {
        let incarnation = load_or_mint_incarnation(data_dir.path()).unwrap();
        cold_dir.path().join(wal_archive_checksum_key(
            "data/",
            4,
            incarnation.as_str(),
            1,
            crc,
        ))
    };
    assert!(marker(crc32c::crc32c(b"uno")).exists());
    assert!(
        !marker(crc32c::crc32c(b"one")).exists(),
        "the stale marker survived the re-upload"
    );
}

/// An archived segment with an extra stale marker keeps its archived
/// status, and the sweep leaves only the matching marker.
#[tokio::test]
async fn the_sweep_removes_a_stale_marker_beside_an_archived_segment() {
    let wal_dir = tempfile::tempdir().unwrap();
    let data_dir = tempfile::tempdir().unwrap();
    let cold_dir = tempfile::tempdir().unwrap();
    let cold = cold_at(cold_dir.path());
    let segments = vec![
        write_segment(wal_dir.path(), 1, b"one"),
        write_segment(wal_dir.path(), 20, b"active"),
    ];
    let mut before = archiver(2, data_dir.path(), &cold);
    assert_eq!(pass(&mut before, &segments).await.uploaded, 1);

    let incarnation = load_or_mint_incarnation(data_dir.path()).unwrap();
    let marker = |crc| {
        cold_dir.path().join(wal_archive_checksum_key(
            "data/",
            2,
            incarnation.as_str(),
            1,
            crc,
        ))
    };
    let stale = marker(crc32c::crc32c(b"xyz"));
    std::fs::write(&stale, b"").unwrap();

    let mut after = archiver(2, data_dir.path(), &cold);
    assert_eq!(pass(&mut after, &segments).await.uploaded, 0);
    assert!(stale.exists(), "the upload pass itself never sweeps");
    assert_eq!(after.sweep_stale_markers().await, 1);
    assert!(!stale.exists());
    assert!(marker(crc32c::crc32c(b"one")).exists());
    assert_eq!(after.sweep_stale_markers().await, 0);
}

/// A wiped data directory mints a new incarnation, so the node reusing its
/// id uploads into a fresh directory instead of matching its old objects.
#[tokio::test]
async fn a_new_incarnation_re_uploads() {
    let wal_dir = tempfile::tempdir().unwrap();
    let old_data = tempfile::tempdir().unwrap();
    let new_data = tempfile::tempdir().unwrap();
    let cold_dir = tempfile::tempdir().unwrap();
    let cold = cold_at(cold_dir.path());
    let segments = vec![
        write_segment(wal_dir.path(), 1, b"one"),
        write_segment(wal_dir.path(), 20, b"active"),
    ];
    let mut old_life = archiver(6, old_data.path(), &cold);
    assert_eq!(pass(&mut old_life, &segments).await.uploaded, 1);

    let mut new_life = archiver(6, new_data.path(), &cold);
    assert_eq!(pass(&mut new_life, &segments).await.uploaded, 1);
    assert!(archived_object(cold_dir.path(), old_data.path(), 6, 1).exists());
    assert!(archived_object(cold_dir.path(), new_data.path(), 6, 1).exists());
}

#[tokio::test]
async fn nodes_sharing_a_bucket_keep_separate_archives() {
    let wal_dir = tempfile::tempdir().unwrap();
    let data_dir = tempfile::tempdir().unwrap();
    let cold_dir = tempfile::tempdir().unwrap();
    let cold = cold_at(cold_dir.path());
    let segments = vec![
        write_segment(wal_dir.path(), 1, b"one"),
        write_segment(wal_dir.path(), 20, b"active"),
    ];
    // Same incarnation on purpose: the node id alone must separate them.
    let mut node_a = archiver(1, data_dir.path(), &cold);
    let mut node_b = archiver(2, data_dir.path(), &cold);
    assert_eq!(pass(&mut node_a, &segments).await.uploaded, 1);
    assert_eq!(
        pass(&mut node_b, &segments).await.uploaded,
        1,
        "node 2 took node 1's object as its own"
    );
    assert!(archived_object(cold_dir.path(), data_dir.path(), 1, 1).exists());
    assert!(archived_object(cold_dir.path(), data_dir.path(), 2, 1).exists());
}

/// A roll that failed at the seal leaves a newer file on disk. The segment
/// still being written is not uploaded.
#[tokio::test]
async fn an_orphan_newer_file_does_not_seal_the_active_segment() {
    let wal_dir = tempfile::tempdir().unwrap();
    let data_dir = tempfile::tempdir().unwrap();
    let cold_dir = tempfile::tempdir().unwrap();
    let cold = cold_at(cold_dir.path());
    let segments = vec![
        write_segment(wal_dir.path(), 1, b"one"),
        write_segment(wal_dir.path(), 20, b"still-open"),
        write_segment(wal_dir.path(), 40, b""),
    ];
    let mut archiver = archiver(8, data_dir.path(), &cold);
    assert_eq!(archiver.archive_segments(&segments, 20).await.uploaded, 1);
    assert!(!archived_object(cold_dir.path(), data_dir.path(), 8, 20).exists());
}
