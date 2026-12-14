// SPDX-License-Identifier: BUSL-1.1

//! io_uring-backed `NodeFetcher` for disk-resident Vamana indexes.
//!
//! `IoUringNodeFetcher` implements `nodedb_vector::vamana::NodeFetcher` using
//! the Data Plane's `UringReader` infrastructure.  It is intentionally
//! `!Send` — one instance lives on a single TPC core alongside the
//! `UringReader` it wraps.
//!
//! ## Pre-fetch model
//!
//! `prefetch_batch` submits `IORING_OP_READ` SQEs for a set of node indices
//! in a single batch, then returns immediately without waiting.  The in-flight
//! reads land asynchronously while the beam-search loop evaluates distances
//! for the *current* frontier.  When `fetch_fp32` is later called for those
//! same indices it collects completions from the ring without re-submitting.
//!
//! If `fetch_fp32` is called for an index that was never pre-fetched (e.g. the
//! entry-point seed), it falls back to a synchronous read via a dedicated
//! single-op submission.
//!
//! ## TPC Page Fault Hazard compliance
//!
//! All reads go through `IORING_OP_READ` (not mmap), so the TPC reactor never
//! takes a major page fault on the vectors block.

use std::collections::HashMap;
use std::os::unix::io::AsRawFd;

use nodedb_vector::vamana::node_fetcher::NodeFetcher;
use nodedb_vector::vamana::storage::{VamanaStorageLayout, vector_offset};

use crate::data::io::aligned_buf::{ALIGNMENT, AlignedBuf};

/// Queue depth for the dedicated Vamana io_uring instance.
const VAMANA_QUEUE_DEPTH: u32 = 128;

/// Base SQE `user_data` tag for synchronous fallback reads in [`IoUringNodeFetcher::read_sync`].
/// Disjoint from valid `u32` node indices (`0..=u32::MAX as u64`); monotonically incremented per
/// fallback read so an orphaned completion cannot alias a later `read_sync` buffer.
const SYNC_TAG_BASE: u64 = 1u64 << 32;

/// io_uring-backed node fetcher for a single Vamana index file.
///
/// `!Send` — lives on one TPC Data Plane core.
pub struct IoUringNodeFetcher {
    ring: io_uring::IoUring,
    file: std::fs::File,
    layout: VamanaStorageLayout,
    /// Completed reads indexed by node index.  Populated by
    /// `drain_completions`; consumed (and cleared) by `fetch_fp32`.
    completed: HashMap<u32, Vec<f32>>,
    /// Number of SQEs currently in-flight (submitted but not yet drained).
    in_flight: u32,
    /// Per-fetch aligned buffer pool.  Recycled across prefetch batches.
    buf_pool: Vec<AlignedBuf>,
    /// Free slots in `buf_pool`.
    free_bufs: Vec<usize>,
    /// Mapping from SQE user_data (node index) → pool slot, so completions
    /// know which buffer to decode.
    pending: HashMap<u32, usize>,
    /// Monotonic tag allocator (`>= SYNC_TAG_BASE`) for synchronous fallback SQEs.
    next_sync_tag: u64,
}

impl IoUringNodeFetcher {
    /// Open a Vamana index file for io_uring-backed vector fetching.
    ///
    /// `pool_size` is the number of pre-allocated aligned read buffers.
    /// A good default is `2 * beam_width` (e.g. 128 for `l_search = 64`).
    pub fn open(
        path: &std::path::Path,
        layout: VamanaStorageLayout,
        pool_size: usize,
    ) -> std::io::Result<Self> {
        let file = std::fs::OpenOptions::new().read(true).open(path)?;
        let ring = io_uring::IoUring::new(VAMANA_QUEUE_DEPTH).map_err(std::io::Error::other)?;

        let (_, buf_size) = vector_buffer_sizes(layout.dim).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "IoUringNodeFetcher: vector buffer size overflow",
            )
        })?;

        let mut buf_pool = Vec::with_capacity(pool_size);
        let mut free_bufs = Vec::with_capacity(pool_size);
        for i in 0..pool_size {
            match AlignedBuf::new(buf_size) {
                Ok(buf) => {
                    buf_pool.push(buf);
                    free_bufs.push(i);
                }
                Err(_) => break,
            }
        }

        if buf_pool.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::OutOfMemory,
                "IoUringNodeFetcher: failed to allocate buffer pool",
            ));
        }

        Ok(Self {
            ring,
            file,
            layout,
            completed: HashMap::new(),
            in_flight: 0,
            buf_pool,
            free_bufs,
            pending: HashMap::new(),
            next_sync_tag: SYNC_TAG_BASE,
        })
    }

    fn alloc_sync_tag(&mut self) -> u64 {
        let tag = self.next_sync_tag;
        self.next_sync_tag = if tag == u64::MAX {
            SYNC_TAG_BASE
        } else {
            tag + 1
        };
        tag
    }

    fn submit_ring_retry_eintr(&mut self) -> std::io::Result<usize> {
        loop {
            match self.ring.submit() {
                Ok(n) => return Ok(n),
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
    }

    fn pop_cqe(&mut self) -> Option<(u64, i32)> {
        self.ring
            .completion()
            .next()
            .map(|cqe| (cqe.user_data(), cqe.result()))
    }

    /// Account for one prefetched CQE, decoding into `completed` on success and
    /// returning its pool slot to `free_bufs`.
    fn process_prefetch_cqe(&mut self, user_data: u64, result: i32) {
        if user_data >= SYNC_TAG_BASE {
            return;
        }
        self.in_flight = self.in_flight.saturating_sub(1);

        let Ok(node_idx) = u32::try_from(user_data) else {
            return;
        };
        let Some(slot) = self.pending.remove(&node_idx) else {
            return;
        };

        if result >= 0
            && let Some((expected, _)) = vector_buffer_sizes(self.layout.dim)
            && (result as usize) >= expected
        {
            let floats = decode_f32_le(
                // SAFETY: io_uring wrote `result` bytes into buf_pool[slot].
                // We only decode `expected` bytes (dim * 4).
                unsafe { self.buf_pool[slot].as_slice(expected) },
                self.layout.dim as usize,
            );
            self.completed.insert(node_idx, floats);
        }
        // Return pool slot regardless of success/failure.
        self.free_bufs.push(slot);
    }

    /// Drain all pending completions into `self.completed`.
    ///
    /// Decodes each buffer as `dim` little-endian `f32` values and stores
    /// the result keyed by node index. Pool buffers are returned to
    /// `free_bufs`.
    fn drain_completions(&mut self) {
        if !self.ring.submission().is_empty() {
            let _ = self.submit_ring_retry_eintr();
        }
        while let Some((user_data, result)) = self.pop_cqe() {
            self.process_prefetch_cqe(user_data, result);
        }
    }

    /// Submit a single synchronous read for `node_idx` and wait specifically for
    /// its completion, demuxing any unrelated prefetch CQEs along the way.
    ///
    /// Used as a fallback when `fetch_fp32` is called for a node that was
    /// never pre-fetched (e.g. the entry-point seed on first query).
    fn read_sync(&mut self, node_idx: u32) -> Option<Vec<f32>> {
        let off = vector_offset(&self.layout, node_idx as u64);
        let dim = self.layout.dim as usize;
        let (needed, buf_size) = vector_buffer_sizes(self.layout.dim)?;
        let buf_size_u32 = u32::try_from(buf_size).ok()?;
        let needed_i32 = i32::try_from(needed).ok()?;

        let mut buf = AlignedBuf::new(buf_size).ok()?;
        let sync_tag = self.alloc_sync_tag();
        let fd = io_uring::types::Fd(self.file.as_raw_fd());
        let op = io_uring::opcode::Read::new(fd, buf.as_mut_ptr(), buf_size_u32)
            .offset(off)
            .build()
            .user_data(sync_tag);

        if self.ring.submission().is_full() {
            self.submit_ring_retry_eintr().ok()?;
            while let Some((user_data, result)) = self.pop_cqe() {
                self.process_prefetch_cqe(user_data, result);
            }
            if self.ring.submission().is_full() {
                return None;
            }
        }
        // SAFETY: `buf` stays alive and pinned on heap until the SQE with
        // `sync_tag` completes (or is forgotten on fatal ring error). Unique
        // sync tags prevent stale completions from aliasing a later call.
        unsafe {
            self.ring.submission().push(&op).ok()?;
        }

        let sync_result = 'wait: loop {
            while let Some((user_data, result)) = self.pop_cqe() {
                if user_data == sync_tag {
                    break 'wait result;
                }
                self.process_prefetch_cqe(user_data, result);
            }
            match self.ring.submit_and_wait(1) {
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(_) => {
                    // Kernel may still reference `buf` for the submitted SQE.
                    std::mem::forget(buf);
                    return None;
                }
            }
        };

        if sync_result < needed_i32 {
            return None;
        }

        // SAFETY: io_uring wrote at least `needed` bytes into `buf`.
        let floats = decode_f32_le(unsafe { buf.as_slice(needed) }, dim);
        Some(floats)
    }
}

impl Drop for IoUringNodeFetcher {
    fn drop(&mut self) {
        while self.in_flight > 0 || !self.pending.is_empty() {
            self.drain_completions();
            if self.in_flight == 0 && self.pending.is_empty() {
                break;
            }
            match self.ring.submit_and_wait(1) {
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(_) => {
                    // Prevent freeing pool buffers while kernel SQEs remain un-reaped.
                    std::mem::forget(std::mem::take(&mut self.buf_pool));
                    break;
                }
            }
        }
    }
}

impl NodeFetcher for IoUringNodeFetcher {
    fn dim(&self) -> usize {
        self.layout.dim as usize
    }

    /// Submit `IORING_OP_READ` SQEs for each index in `indices`.
    ///
    /// Indices that are already completed (from a prior prefetch), already
    /// in-flight, or cannot get a pool buffer are silently skipped —
    /// `fetch_fp32` will handle them via a sync fallback.
    fn prefetch_batch(&mut self, indices: &[u32]) {
        // Drain any already-completed CQEs to free pool slots.
        self.drain_completions();

        let Some((_, buf_size)) = vector_buffer_sizes(self.layout.dim) else {
            return;
        };
        let Ok(buf_size_u32) = u32::try_from(buf_size) else {
            return;
        };
        let fd = io_uring::types::Fd(self.file.as_raw_fd());

        for &node_idx in indices {
            if self.in_flight >= VAMANA_QUEUE_DEPTH {
                break;
            }
            if (node_idx as u64) >= self.layout.num_nodes {
                continue;
            }
            // Skip: already completed, already in-flight.
            if self.completed.contains_key(&node_idx) || self.pending.contains_key(&node_idx) {
                continue;
            }
            // Skip: no free buffer.
            let Some(slot) = self.free_bufs.pop() else {
                continue;
            };
            // Grow pool buffer to required size if needed (shouldn't happen
            // since pool is sized at open, but guard against it).
            if self.buf_pool[slot].capacity() < buf_size {
                self.free_bufs.push(slot);
                continue;
            }

            let off = vector_offset(&self.layout, node_idx as u64);
            let op =
                io_uring::opcode::Read::new(fd, self.buf_pool[slot].as_mut_ptr(), buf_size_u32)
                    .offset(off)
                    .build()
                    .user_data(node_idx as u64);

            // SAFETY: buf_pool[slot] outlives the SQE and completion.
            // `self.pending` keeps the slot reserved until drain.
            let pushed = unsafe { self.ring.submission().push(&op).is_ok() };
            if pushed {
                self.pending.insert(node_idx, slot);
                self.in_flight += 1;
            } else {
                // SQ full — return the slot and flush before retrying later.
                self.free_bufs.push(slot);
                break;
            }
        }

        // Flush the submission queue to the kernel without waiting.
        let _ = self.submit_ring_retry_eintr();
    }

    fn fetch_fp32(&mut self, idx: u32) -> Option<Vec<f32>> {
        // Drain any completions that arrived since last prefetch/fetch.
        self.drain_completions();

        // Happy path: pre-fetch already landed.
        if let Some(v) = self.completed.remove(&idx) {
            return Some(v);
        }

        // Wait specifically until `idx` finishes if it is already in flight.
        while self.pending.contains_key(&idx) {
            match self.ring.submit_and_wait(1) {
                Ok(_) => self.drain_completions(),
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {
                    self.drain_completions();
                }
                Err(_) => break,
            }
            if let Some(v) = self.completed.remove(&idx) {
                return Some(v);
            }
        }
        if self.pending.contains_key(&idx) {
            return None;
        }

        // Fallback: index was never pre-fetched (entry-point seed) or its prefetch failed.
        if (idx as u64) < self.layout.num_nodes {
            return self.read_sync(idx);
        }

        None
    }
}

/// Returns `(needed_bytes, aligned_buf_size)` for `dim` `f32` elements, or
/// `None` if `dim * 4`, alignment, or io_uring `i32`/`u32` byte bounds overflow.
#[inline]
fn vector_buffer_sizes(dim: u32) -> Option<(usize, usize)> {
    let needed = (dim as usize).checked_mul(4)?;
    i32::try_from(needed).ok()?;
    let align_mask = ALIGNMENT - 1;
    let buf_size = needed.checked_add(align_mask)? & !align_mask;
    u32::try_from(buf_size).ok()?;
    Some((needed, buf_size))
}

/// Decode `dim` little-endian `f32` values from a byte slice.
///
/// `bytes` must be at least `dim * 4` bytes long.
fn decode_f32_le(bytes: &[u8], dim: usize) -> Vec<f32> {
    // `dim` originates in the validated Vamana layout; the byte slice remains
    // the direct proof for this allocation bound.
    let mut out = Vec::with_capacity(bytes.len() / 4);
    for i in 0..dim {
        let start = i * 4;
        let val = f32::from_le_bytes([
            bytes[start],
            bytes[start + 1],
            bytes[start + 2],
            bytes[start + 3],
        ]);
        out.push(val);
    }
    out
}

#[cfg(test)]
mod tests {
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
        fetcher.prefetch_batch(&[0, 1, 2, 3]);

        // Un-prefetched sync fallback while prefetches are in flight must not
        // consume prefetch CQEs or leak buffer pool slots.
        let sync_got = fetcher.fetch_fp32(7).unwrap();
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

    #[test]
    fn prefetch_batch_caps_in_flight_at_queue_depth() {
        let dir = tempfile::tempdir().unwrap();
        let count = VAMANA_QUEUE_DEPTH + 32;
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

        let mut fetcher = IoUringNodeFetcher::open(&path, layout, count as usize).unwrap();
        let batch: Vec<u32> = (0..count).collect();
        fetcher.prefetch_batch(&batch);
        assert!(fetcher.in_flight <= VAMANA_QUEUE_DEPTH);
        assert!(fetcher.pending.len() <= VAMANA_QUEUE_DEPTH as usize);

        for i in 0..count {
            assert_eq!(fetcher.fetch_fp32(i).unwrap(), vecs[i as usize]);
        }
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
}
