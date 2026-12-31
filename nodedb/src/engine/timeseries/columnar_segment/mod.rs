// SPDX-License-Identifier: BUSL-1.1

//! Columnar segment writer and reader for time-partitioned storage.
//!
//! Flushes columnar memtable data to per-column files within a partition
//! directory. Each column is stored as a separate file for projection
//! pushdown (only read columns the query needs).
//!
//! Layout per partition directory:
//! ```text
//! {collection}/ts-{start}_{end}/
//! ├── timestamp.col       # Codec-compressed i64 timestamps
//! ├── value.col           # Codec-compressed f64 values
//! ├── {tag}.sym           # Symbol dictionary for tag columns
//! ├── {tag}.col           # u32 symbol IDs (raw LE or codec-compressed)
//! ├── {field}.col         # DECIMAL/UUID/BOOLEAN fixed-width cells (see `fixed_cells`)
//! ├── schema.json         # Column names, types, and codecs
//! └── partition.meta      # PartitionMeta + per-column statistics (JSON)
//! ```
//!
//! Every column keeps SQL NULL apart from every value: an integer, float or
//! time file carries NULL flags (see `validity`), a `fixed_cells` file a
//! presence byte per cell, and a dictionary file the NULL symbol id.

pub mod encrypt;
pub mod mmap;

mod codec;
mod error;
mod file_names;
mod fixed_cells;
mod reader;
mod schema;
#[cfg(test)]
pub(crate) mod test_partition;
mod util;
mod validity;
mod writer;

pub use error::SegmentError;
pub use file_names::{column_file_name, symbol_file_name};
pub use mmap::{ColumnMmap, observability};
pub use reader::ColumnarSegmentReader;
pub use writer::{ColumnarSegmentWriter, StagedPartitionOptions, write_partition_meta};
