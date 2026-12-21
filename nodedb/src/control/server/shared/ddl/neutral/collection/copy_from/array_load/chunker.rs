// SPDX-License-Identifier: BUSL-1.1

//! Chunking of a bulk load's rows into cell batches, one batch per vShard.

use std::collections::HashMap;

use nodedb_sql::types_array::ArrayInsertRow;

/// The encoded size one load chunk targets: 4 MiB of `ArrayPutCell`
/// msgpack, by the per-row upper bound.
///
/// One chunk is one `ArrayOp::Put`: one plan, one WAL record and one Data
/// Plane batch. 4 MiB stays far under the 64 MiB WAL record cap, so a chunk
/// never fails at the WAL append. It keeps the Control Plane's per-chunk
/// buffers small, so a load holds its input plus a few chunks. It is large
/// enough that the per-chunk costs (one plan, one WAL append, one SPSC round
/// trip) spread over tens of thousands of cells.
pub(crate) const ARRAY_COPY_CHUNK_BYTES: usize = 4 * 1024 * 1024;

/// How many chunk sizes of rows the chunker holds across all its vShard
/// buckets. Past it the fullest bucket dispatches, so a load that touches
/// many shards still holds bounded memory.
const PENDING_CHUNKS: usize = 4;

/// One chunk to dispatch: its rows, all bound for one vShard, in input
/// order, and the 1-based number of its first row.
pub(super) struct Chunk {
    pub rows: Vec<ArrayInsertRow>,
    pub first_row: usize,
}

struct Bucket {
    rows: Vec<ArrayInsertRow>,
    bytes: usize,
    first_row: usize,
}

/// Buckets rows by the vShard their tile routes to and hands out a bucket as
/// a chunk once it reaches the chunk size.
///
/// A repeated coordinate routes to the same vShard, so it lands in the same
/// bucket after its first write. Chunks of one bucket dispatch in input
/// order, so the last write of a coordinate wins.
pub(super) struct ArrayChunker {
    chunk_bytes: usize,
    pending_cap: usize,
    pending: usize,
    buckets: HashMap<u32, Bucket>,
}

impl ArrayChunker {
    pub(super) fn new(chunk_bytes: usize) -> Self {
        Self {
            chunk_bytes,
            pending_cap: chunk_bytes.saturating_mul(PENDING_CHUNKS),
            pending: 0,
            buckets: HashMap::new(),
        }
    }

    /// Add row `row_no`, bound for `vshard`, whose cell encodes to at most
    /// `bound` bytes. Returns a chunk to dispatch now: the row's bucket once
    /// it reaches the chunk size, else the fullest bucket once the pending
    /// total reaches its cap.
    pub(super) fn push(
        &mut self,
        vshard: u32,
        row_no: usize,
        row: ArrayInsertRow,
        bound: usize,
    ) -> Option<Chunk> {
        let bucket = self.buckets.entry(vshard).or_insert_with(|| Bucket {
            rows: Vec::new(),
            bytes: 0,
            first_row: row_no,
        });
        if bucket.rows.is_empty() {
            bucket.first_row = row_no;
        }
        bucket.rows.push(row);
        bucket.bytes += bound;
        self.pending += bound;
        if bucket.bytes >= self.chunk_bytes {
            return self.take(vshard);
        }
        if self.pending >= self.pending_cap {
            let fullest = self
                .buckets
                .iter()
                .max_by_key(|(_, b)| b.bytes)
                .map(|(&v, _)| v)?;
            return self.take(fullest);
        }
        None
    }

    /// The buckets left at the end of the input, as chunks in the order of
    /// their first rows.
    pub(super) fn finish(&mut self) -> Vec<Chunk> {
        self.pending = 0;
        let mut chunks: Vec<Chunk> = self
            .buckets
            .drain()
            .map(|(_, bucket)| bucket)
            .filter(|b| !b.rows.is_empty())
            .map(|b| Chunk {
                rows: b.rows,
                first_row: b.first_row,
            })
            .collect();
        chunks.sort_by_key(|c| c.first_row);
        chunks
    }

    fn take(&mut self, vshard: u32) -> Option<Chunk> {
        let bucket = self.buckets.remove(&vshard)?;
        self.pending -= bucket.bytes;
        Some(Chunk {
            rows: bucket.rows,
            first_row: bucket.first_row,
        })
    }
}

#[cfg(test)]
#[path = "chunker_tests.rs"]
mod tests;
