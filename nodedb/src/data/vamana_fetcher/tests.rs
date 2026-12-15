// SPDX-License-Identifier: BUSL-1.1

//! Tests of the io_uring Vamana node fetcher.

use std::io::Write;

use nodedb_vector::vamana::storage::VamanaStorageLayout;

use super::*;

/// Write a minimal Vamana vectors block (no adjacency, no header) to a
/// temp file and verify that `IoUringNodeFetcher` reads it correctly.
fn write_vectors_file(path: &std::path::Path, vectors: &[Vec<f32>]) {
    let mut f = std::fs::File::create(path).unwrap();
    for vec in vectors {
        for &x in vec {
            f.write_all(&x.to_le_bytes()).unwrap();
        }
    }
    f.sync_all().unwrap();
}

#[test]
fn fetch_single_node_no_prefetch() {
    let dir = tempfile::tempdir().unwrap();
    let vecs = vec![
        vec![1.0_f32, 2.0, 3.0, 4.0],
        vec![5.0_f32, 6.0, 7.0, 8.0],
        vec![9.0_f32, 10.0, 11.0, 12.0],
    ];
    let dim = 4u32;
    let n = vecs.len() as u64;

    // Build a layout with adjacency_offset = HEADER_BYTES = 64, r = 0.
    // vectors_offset = 64 + 0 * 4 * 3 = 64.
    // We write the vectors block starting at byte 0 of our test file,
    // so we create a layout where vectors_offset = 0.
    let layout = VamanaStorageLayout {
        dim,
        r: 0,
        alpha: 1.2,
        num_nodes: n,
        entry: 0,
        adjacency_offset: 0,
        vectors_offset: 0,
    };

    let path = dir.path().join("vamana.vec");
    write_vectors_file(&path, &vecs);

    let mut fetcher = IoUringNodeFetcher::open(&path, layout, 8).unwrap();

    let got = fetcher.fetch_fp32(1).unwrap();
    assert_eq!(got, vecs[1], "node 1 vector mismatch");
}

#[test]
fn prefetch_batch_then_fetch() {
    let dir = tempfile::tempdir().unwrap();
    let vecs: Vec<Vec<f32>> = (0..8u32)
        .map(|i| vec![i as f32, (i + 1) as f32, (i + 2) as f32, (i + 3) as f32])
        .collect();
    let dim = 4u32;
    let n = vecs.len() as u64;

    let layout = VamanaStorageLayout {
        dim,
        r: 0,
        alpha: 1.2,
        num_nodes: n,
        entry: 0,
        adjacency_offset: 0,
        vectors_offset: 0,
    };

    let path = dir.path().join("vamana.vec");
    write_vectors_file(&path, &vecs);

    let mut fetcher = IoUringNodeFetcher::open(&path, layout, 8).unwrap();

    // Pre-fetch nodes 0..4 in one batch.
    fetcher.prefetch_batch(&[0, 1, 2, 3]);

    for i in 0u32..4 {
        let got = fetcher.fetch_fp32(i).unwrap();
        assert_eq!(
            got, vecs[i as usize],
            "node {i} vector mismatch after prefetch"
        );
    }
}

#[test]
fn out_of_range_returns_none() {
    let dir = tempfile::tempdir().unwrap();
    let vecs = vec![vec![1.0_f32, 2.0]];
    let layout = VamanaStorageLayout {
        dim: 2,
        r: 0,
        alpha: 1.2,
        num_nodes: 1,
        entry: 0,
        adjacency_offset: 0,
        vectors_offset: 0,
    };
    let path = dir.path().join("v.vec");
    write_vectors_file(&path, &vecs);

    let mut fetcher = IoUringNodeFetcher::open(&path, layout, 4).unwrap();
    assert!(fetcher.fetch_fp32(99).is_none());
}

#[test]
fn decode_f32_le_roundtrip() {
    let values = vec![1.5_f32, -3.25, 0.0, f32::MAX];
    let bytes: Vec<u8> = values.iter().flat_map(|x| x.to_le_bytes()).collect();
    let decoded = decode_f32_le(&bytes, values.len());
    assert_eq!(decoded, values);
}

#[test]
fn read_sync_with_pending_prefetches_preserves_prefetched_nodes() {
    let dir = tempfile::tempdir().unwrap();
    let vecs: Vec<Vec<f32>> = (0..8u32)
        .map(|i| vec![i as f32, (i + 1) as f32, (i + 2) as f32, (i + 3) as f32])
        .collect();
    let layout = VamanaStorageLayout {
        dim: 4,
        r: 0,
        alpha: 1.2,
        num_nodes: vecs.len() as u64,
        entry: 0,
        adjacency_offset: 0,
        vectors_offset: 0,
    };
    let path = dir.path().join("vamana.vec");
    write_vectors_file(&path, &vecs);

    let mut fetcher = IoUringNodeFetcher::open(&path, layout, 8).unwrap();
    // Queued, not submitted: the sync read submits them with its own SQE, so
    // their completions reach the sync read's wait and must be demuxed there.
    fetcher.queue_prefetches(&[0, 1, 2, 3]);

    // Un-prefetched sync fallback while prefetches are in flight must not
    // consume prefetch CQEs or leak buffer pool slots.
    // `read_sync` directly: `fetch_fp32` would submit the queue first.
    let sync_got = fetcher.read_sync(7).unwrap();
    assert_eq!(sync_got, vecs[7]);

    for i in 0u32..4 {
        let got = fetcher.fetch_fp32(i).unwrap();
        assert_eq!(got, vecs[i as usize], "prefetched node {i}");
    }
    assert!(fetcher.pending.is_empty());
    assert_eq!(fetcher.free_bufs.len(), 8);
}

#[test]
fn drop_with_pending_prefetches_drains_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let vecs: Vec<Vec<f32>> = (0..8u32)
        .map(|i| vec![i as f32, (i + 1) as f32, (i + 2) as f32, (i + 3) as f32])
        .collect();
    let layout = VamanaStorageLayout {
        dim: 4,
        r: 0,
        alpha: 1.2,
        num_nodes: vecs.len() as u64,
        entry: 0,
        adjacency_offset: 0,
        vectors_offset: 0,
    };
    let path = dir.path().join("vamana.vec");
    write_vectors_file(&path, &vecs);

    let mut fetcher = IoUringNodeFetcher::open(&path, layout, 8).unwrap();
    fetcher.prefetch_batch(&[0, 1, 2, 3]);
    drop(fetcher);
}

#[test]
fn alloc_sync_tag_generates_unique_disjoint_tags_and_wraps() {
    let dir = tempfile::tempdir().unwrap();
    let vecs = vec![vec![1.0_f32, 2.0]];
    let layout = VamanaStorageLayout {
        dim: 2,
        r: 0,
        alpha: 1.2,
        num_nodes: 1,
        entry: 0,
        adjacency_offset: 0,
        vectors_offset: 0,
    };
    let path = dir.path().join("v.vec");
    write_vectors_file(&path, &vecs);

    let mut fetcher = IoUringNodeFetcher::open(&path, layout, 2).unwrap();
    assert_eq!(fetcher.alloc_sync_tag(), SYNC_TAG_BASE);
    assert_eq!(fetcher.alloc_sync_tag(), SYNC_TAG_BASE + 1);

    fetcher.next_sync_tag = u64::MAX;
    assert_eq!(fetcher.alloc_sync_tag(), u64::MAX);
    assert_eq!(fetcher.alloc_sync_tag(), SYNC_TAG_BASE);
}

#[test]
fn stale_sync_cqe_tag_is_ignored_without_affecting_in_flight() {
    let dir = tempfile::tempdir().unwrap();
    let vecs: Vec<Vec<f32>> = (0..4u32)
        .map(|i| vec![i as f32, (i + 1) as f32, (i + 2) as f32, (i + 3) as f32])
        .collect();
    let layout = VamanaStorageLayout {
        dim: 4,
        r: 0,
        alpha: 1.2,
        num_nodes: vecs.len() as u64,
        entry: 0,
        adjacency_offset: 0,
        vectors_offset: 0,
    };
    let path = dir.path().join("vamana.vec");
    write_vectors_file(&path, &vecs);

    let mut fetcher = IoUringNodeFetcher::open(&path, layout, 4).unwrap();
    fetcher.prefetch_batch(&[0, 1]);
    let before = fetcher.in_flight;

    fetcher.process_prefetch_cqe(SYNC_TAG_BASE, 16);
    fetcher.process_prefetch_cqe(u64::MAX, -5);
    assert_eq!(fetcher.in_flight, before);

    assert_eq!(fetcher.fetch_fp32(0).unwrap(), vecs[0]);
    assert_eq!(fetcher.fetch_fp32(1).unwrap(), vecs[1]);
    assert_eq!(fetcher.fetch_fp32(3).unwrap(), vecs[3]);
}

fn small_file(
    count: u32,
) -> (
    tempfile::TempDir,
    std::path::PathBuf,
    Vec<Vec<f32>>,
    VamanaStorageLayout,
) {
    let dir = tempfile::tempdir().unwrap();
    let vecs: Vec<Vec<f32>> = (0..count)
        .map(|i| vec![i as f32, (i + 1) as f32, (i + 2) as f32, (i + 3) as f32])
        .collect();
    let layout = VamanaStorageLayout {
        dim: 4,
        r: 0,
        alpha: 1.2,
        num_nodes: vecs.len() as u64,
        entry: 0,
        adjacency_offset: 0,
        vectors_offset: 0,
    };
    let path = dir.path().join("vamana.vec");
    write_vectors_file(&path, &vecs);
    (dir, path, vecs, layout)
}

#[test]
fn prefetch_batch_caps_in_flight_at_queue_depth() {
    let (_dir, path, _vecs, layout) = small_file(4);
    let mut fetcher = IoUringNodeFetcher::open(&path, layout, 4).unwrap();
    // A full queue admits no read, whatever the submission ring has room for.
    fetcher.in_flight = VAMANA_QUEUE_DEPTH;
    fetcher.queue_prefetches(&[0, 1]);
    assert!(fetcher.pending.is_empty(), "a read passed the queue depth");
    fetcher.in_flight = 0;
}

#[test]
fn a_sync_read_reaps_until_it_fits_under_the_queue_depth() {
    let count = VAMANA_QUEUE_DEPTH + 1;
    let (_dir, path, vecs, layout) = small_file(count);
    let mut fetcher = IoUringNodeFetcher::open(&path, layout, count as usize).unwrap();
    let queued: Vec<u32> = (0..VAMANA_QUEUE_DEPTH).collect();
    fetcher.queue_prefetches(&queued);
    assert_eq!(fetcher.in_flight, VAMANA_QUEUE_DEPTH);

    let last = VAMANA_QUEUE_DEPTH;
    // `read_sync` directly: `fetch_fp32` reaps completions first and would
    // hide a sync read that went past the queue depth.
    assert_eq!(fetcher.read_sync(last).unwrap(), vecs[last as usize]);
    assert!(
        fetcher.in_flight < VAMANA_QUEUE_DEPTH,
        "the sync read went past the queue depth"
    );
    for i in 0..VAMANA_QUEUE_DEPTH {
        assert_eq!(fetcher.fetch_fp32(i).unwrap(), vecs[i as usize]);
    }
}

#[test]
fn queued_reads_the_kernel_never_took_hold_no_buffer() {
    let (_dir, path, _vecs, layout) = small_file(4);
    let mut fetcher = IoUringNodeFetcher::open(&path, layout, 4).unwrap();
    fetcher.queue_prefetches(&[0, 1, 2]);
    assert!(
        !fetcher.kernel_holds_buffers(),
        "SQEs still in the submission ring were counted as in the kernel"
    );
}

#[test]
fn a_reaped_sync_completion_releases_its_orphaned_buffer() {
    let (_dir, path, _vecs, layout) = small_file(2);
    let mut fetcher = IoUringNodeFetcher::open(&path, layout, 2).unwrap();
    let tag = fetcher.alloc_sync_tag();
    fetcher
        .orphans
        .insert(tag, AlignedBuf::new(ALIGNMENT).unwrap());
    fetcher.process_prefetch_cqe(tag, 16);
    assert!(fetcher.orphans.is_empty());
}

#[test]
fn a_failed_ring_reads_every_node_from_the_file() {
    let (_dir, path, vecs, layout) = small_file(4);
    let mut fetcher = IoUringNodeFetcher::open(&path, layout, 4).unwrap();
    fetcher.queue_prefetches(&[0, 1]);
    fetcher.ring_failed = true;
    for i in 0u32..4 {
        assert_eq!(fetcher.fetch_fp32(i).unwrap(), vecs[i as usize], "node {i}");
    }
    assert_eq!(fetcher.fetch_fp32(9), None);
    // The ring is not touched again: the queued reads were never submitted.
    assert_eq!(
        fetcher.ring.submission().len(),
        2,
        "a failed ring was submitted to again"
    );
}

#[test]
fn vector_buffer_sizes_rejects_overflow() {
    assert!(vector_buffer_sizes((i32::MAX as u32 / 4) + 1).is_none());
    assert!(vector_buffer_sizes(u32::MAX).is_none());
    let (needed, aligned) = vector_buffer_sizes(4).unwrap();
    assert_eq!(needed, 16);
    assert_eq!(aligned % ALIGNMENT, 0);
    assert!(aligned >= needed);
}
