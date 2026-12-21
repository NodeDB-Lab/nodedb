// SPDX-License-Identifier: BUSL-1.1

//! `SparseIndex` construction, queries, and serialization.
//!
//! File format:
//! ```text
//! [4 bytes] version (LE u32, currently 1)
//! [4 bytes] block_size (LE u32, rows per block)
//! [4 bytes] block_count (LE u32)
//! [4 bytes] column_count (LE u32)
//! [column_count × (2 + name_len) bytes] column names (LE u16 length + UTF-8)
//! [block_count × BlockEntry bytes] block entries
//!
//! BlockEntry:
//!   [4 bytes] row_offset (LE u32)
//!   [4 bytes] row_count (LE u32)
//!   [8 bytes] min_ts (LE i64)
//!   [8 bytes] max_ts (LE i64)
//!   [column_count × 16 bytes] per-column stats (min: f64 LE, max: f64 LE)
//! ```

use super::super::columnar_memtable::{ColumnData, ColumnType, ColumnarSchema};
use super::types::{BlockColumnStats, BlockEntry, BlockPredicate, SparseIndex, SparseIndexError};

/// Current file format version.
const FORMAT_VERSION: u32 = 1;

impl SparseIndex {
    /// Build a sparse index from raw column data at flush time.
    ///
    /// Scans the column data in blocks of `block_size` rows, computing
    /// per-block timestamp ranges and per-column min/max statistics.
    pub fn build(
        columns: &[ColumnData],
        schema: &ColumnarSchema,
        row_count: u64,
        block_size: usize,
    ) -> Self {
        let block_size = block_size.max(64); // minimum 64 rows per block
        let total_rows = row_count as usize;
        let block_count = if total_rows == 0 {
            0
        } else {
            total_rows.div_ceil(block_size)
        };

        let column_names: Vec<String> = schema.columns.iter().map(|(n, _)| n.clone()).collect();
        let ts_idx = schema.timestamp_idx;

        let mut blocks = Vec::with_capacity(block_count);

        for block_idx in 0..block_count {
            let row_start = block_idx * block_size;
            let row_end = (row_start + block_size).min(total_rows);
            let count = row_end - row_start;

            let (min_ts, max_ts) = if ts_idx < columns.len() {
                compute_ts_range(&columns[ts_idx], row_start, row_end)
            } else {
                (i64::MIN, i64::MAX)
            };

            let column_stats: Vec<BlockColumnStats> = columns
                .iter()
                .zip(schema.columns.iter())
                .map(|(col, (_, col_type))| compute_block_stats(col, *col_type, row_start, row_end))
                .collect();

            blocks.push(BlockEntry {
                row_offset: row_start as u32,
                row_count: count as u32,
                min_ts,
                max_ts,
                column_stats,
            });
        }

        Self {
            block_size: block_size as u32,
            column_names,
            blocks,
        }
    }

    // -- Query methods --

    /// Find blocks whose timestamp range overlaps `[start_ms, end_ms]`.
    ///
    /// Returns indices into `self.blocks`. Uses binary search for the start
    /// and scans forward until blocks no longer overlap.
    pub fn blocks_in_time_range(&self, start_ms: i64, end_ms: i64) -> Vec<usize> {
        if self.blocks.is_empty() {
            return Vec::new();
        }

        let first = self.blocks.partition_point(|b| b.max_ts < start_ms);

        let mut result = Vec::new();
        for (i, block) in self.blocks.iter().enumerate().skip(first) {
            if block.min_ts > end_ms {
                break;
            }
            result.push(i);
        }
        result
    }

    /// Filter blocks by time range AND predicates.
    ///
    /// Returns indices of blocks that might contain matching rows.
    /// Blocks are skipped if their timestamp range doesn't overlap OR
    /// if any predicate's min/max check rules them out.
    pub fn filter_blocks(
        &self,
        start_ms: i64,
        end_ms: i64,
        predicates: &[BlockPredicate],
    ) -> Vec<usize> {
        let time_blocks = self.blocks_in_time_range(start_ms, end_ms);

        if predicates.is_empty() {
            return time_blocks;
        }

        time_blocks
            .into_iter()
            .filter(|&block_idx| {
                let block = &self.blocks[block_idx];
                predicates.iter().all(|pred| {
                    let col_idx = pred.column_idx();
                    if col_idx < block.column_stats.len() {
                        pred.might_match(&block.column_stats[col_idx])
                    } else {
                        true
                    }
                })
            })
            .collect()
    }

    /// Total row count across all blocks.
    pub fn total_rows(&self) -> u64 {
        self.blocks.iter().map(|b| b.row_count as u64).sum()
    }

    /// Number of blocks.
    pub fn block_count(&self) -> usize {
        self.blocks.len()
    }

    /// Row range for a specific block.
    pub fn block_row_range(&self, block_idx: usize) -> (usize, usize) {
        let block = &self.blocks[block_idx];
        let start = block.row_offset as usize;
        let end = start + block.row_count as usize;
        (start, end)
    }

    /// Find column index by name.
    pub fn column_index(&self, name: &str) -> Option<usize> {
        self.column_names.iter().position(|n| n == name)
    }

    // -- Serialization --

    /// Serialize to binary format.
    pub fn to_bytes(&self) -> Vec<u8> {
        let col_count = self.column_names.len();
        let mut buf =
            Vec::with_capacity(16 + col_count * 32 + self.blocks.len() * (24 + col_count * 16));

        buf.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
        buf.extend_from_slice(&self.block_size.to_le_bytes());
        buf.extend_from_slice(&(self.blocks.len() as u32).to_le_bytes());
        buf.extend_from_slice(&(col_count as u32).to_le_bytes());

        for name in &self.column_names {
            let name_bytes = name.as_bytes();
            buf.extend_from_slice(&(name_bytes.len() as u16).to_le_bytes());
            buf.extend_from_slice(name_bytes);
        }

        for block in &self.blocks {
            buf.extend_from_slice(&block.row_offset.to_le_bytes());
            buf.extend_from_slice(&block.row_count.to_le_bytes());
            buf.extend_from_slice(&block.min_ts.to_le_bytes());
            buf.extend_from_slice(&block.max_ts.to_le_bytes());
            for stats in &block.column_stats {
                buf.extend_from_slice(&stats.min.to_le_bytes());
                buf.extend_from_slice(&stats.max.to_le_bytes());
            }
        }

        buf
    }

    /// Deserialize from binary format.
    pub fn from_bytes(data: &[u8]) -> Result<Self, SparseIndexError> {
        if data.len() < 16 {
            return Err(SparseIndexError::Truncated);
        }

        let version = u32::from_le_bytes([data[0], data[1], data[2], data[3]]);
        if version != FORMAT_VERSION {
            return Err(SparseIndexError::UnsupportedVersion(version));
        }

        let block_size = u32::from_le_bytes([data[4], data[5], data[6], data[7]]);
        let block_count =
            usize::try_from(u32::from_le_bytes([data[8], data[9], data[10], data[11]]))
                .map_err(|_| SparseIndexError::Corrupt("block count exceeds usize".into()))?;
        let col_count =
            usize::try_from(u32::from_le_bytes([data[12], data[13], data[14], data[15]]))
                .map_err(|_| SparseIndexError::Corrupt("column count exceeds usize".into()))?;

        let mut pos = 16;

        // Every column name consumes its u16 length field, so reject a forged
        // cardinality before allocating or entering a potentially huge loop.
        let remaining = data.len() - pos;
        if col_count > remaining / 2 {
            return Err(SparseIndexError::Truncated);
        }
        let mut column_names = Vec::new();
        for _ in 0..col_count {
            if pos + 2 > data.len() {
                return Err(SparseIndexError::Truncated);
            }
            let name_len = u16::from_le_bytes([data[pos], data[pos + 1]]) as usize;
            pos += 2;
            if pos + name_len > data.len() {
                return Err(SparseIndexError::Truncated);
            }
            let name = std::str::from_utf8(&data[pos..pos + name_len])
                .map_err(|_| SparseIndexError::Corrupt("invalid UTF-8 column name".into()))?
                .to_string();
            pos += name_len;
            column_names.push(name);
        }

        let entry_size = col_count
            .checked_mul(16)
            .and_then(|stats_bytes| 24usize.checked_add(stats_bytes))
            .ok_or_else(|| SparseIndexError::Corrupt("sparse-index entry size overflow".into()))?;
        let remaining = data.len().saturating_sub(pos);
        if block_count > remaining / entry_size {
            return Err(SparseIndexError::Truncated);
        }
        let mut blocks = Vec::new();
        for _ in 0..block_count {
            if pos + entry_size > data.len() {
                return Err(SparseIndexError::Truncated);
            }

            let row_offset =
                u32::from_le_bytes([data[pos], data[pos + 1], data[pos + 2], data[pos + 3]]);
            let row_count =
                u32::from_le_bytes([data[pos + 4], data[pos + 5], data[pos + 6], data[pos + 7]]);
            let min_ts = i64::from_le_bytes([
                data[pos + 8],
                data[pos + 9],
                data[pos + 10],
                data[pos + 11],
                data[pos + 12],
                data[pos + 13],
                data[pos + 14],
                data[pos + 15],
            ]);
            let max_ts = i64::from_le_bytes([
                data[pos + 16],
                data[pos + 17],
                data[pos + 18],
                data[pos + 19],
                data[pos + 20],
                data[pos + 21],
                data[pos + 22],
                data[pos + 23],
            ]);
            pos += 24;

            let mut column_stats = Vec::new();
            for _ in 0..col_count {
                let min = f64::from_le_bytes([
                    data[pos],
                    data[pos + 1],
                    data[pos + 2],
                    data[pos + 3],
                    data[pos + 4],
                    data[pos + 5],
                    data[pos + 6],
                    data[pos + 7],
                ]);
                let max = f64::from_le_bytes([
                    data[pos + 8],
                    data[pos + 9],
                    data[pos + 10],
                    data[pos + 11],
                    data[pos + 12],
                    data[pos + 13],
                    data[pos + 14],
                    data[pos + 15],
                ]);
                pos += 16;
                column_stats.push(BlockColumnStats { min, max });
            }

            blocks.push(BlockEntry {
                row_offset,
                row_count,
                min_ts,
                max_ts,
                column_stats,
            });
        }

        Ok(Self {
            block_size,
            column_names,
            blocks,
        })
    }
}

// ---------------------------------------------------------------------------
// Internal stat helpers
// ---------------------------------------------------------------------------

fn compute_ts_range(col: &ColumnData, row_start: usize, row_end: usize) -> (i64, i64) {
    match col {
        ColumnData::Timestamp(v) => {
            let slice = &v[row_start..row_end];
            if slice.is_empty() {
                return (i64::MAX, i64::MIN);
            }
            let mut min = slice[0];
            let mut max = slice[0];
            for &ts in &slice[1..] {
                if ts < min {
                    min = ts;
                }
                if ts > max {
                    max = ts;
                }
            }
            (min, max)
        }
        _ => (i64::MIN, i64::MAX),
    }
}

fn compute_block_stats(
    col: &ColumnData,
    col_type: ColumnType,
    row_start: usize,
    row_end: usize,
) -> BlockColumnStats {
    match (col, col_type) {
        (ColumnData::Timestamp(v), ColumnType::Timestamp(_)) => {
            let slice = &v[row_start..row_end];
            if slice.is_empty() {
                return BlockColumnStats::none();
            }
            let mut min = slice[0];
            let mut max = slice[0];
            for &val in &slice[1..] {
                if val < min {
                    min = val;
                }
                if val > max {
                    max = val;
                }
            }
            BlockColumnStats {
                min: min as f64,
                max: max as f64,
            }
        }
        (ColumnData::Float64(v), ColumnType::Float64) => {
            let slice = &v[row_start..row_end];
            if slice.is_empty() {
                return BlockColumnStats::none();
            }
            let mut min = slice[0];
            let mut max = slice[0];
            for &val in &slice[1..] {
                if val < min {
                    min = val;
                }
                if val > max {
                    max = val;
                }
            }
            BlockColumnStats { min, max }
        }
        (ColumnData::Int64(v), ColumnType::Int64) => {
            let slice = &v[row_start..row_end];
            if slice.is_empty() {
                return BlockColumnStats::none();
            }
            let mut min = slice[0];
            let mut max = slice[0];
            for &val in &slice[1..] {
                if val < min {
                    min = val;
                }
                if val > max {
                    max = val;
                }
            }
            BlockColumnStats {
                min: min as f64,
                max: max as f64,
            }
        }
        (ColumnData::Symbol(_), ColumnType::Symbol) => BlockColumnStats::none(),
        _ => BlockColumnStats::none(),
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
#[path = "index_tests.rs"]
mod tests;
