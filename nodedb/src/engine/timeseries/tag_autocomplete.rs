// SPDX-License-Identifier: BUSL-1.1

//! Tag value autocomplete: `SHOW TAG VALUES FOR 'host' FROM metrics`.
//!
//! Returns all distinct values for a tag column by reading from the symbol
//! dictionary only — no data scan required. O(1) per partition since the
//! dictionary is stored as a small JSON file alongside the column data.
//!
//! For in-memory memtable data, reads directly from the per-column
//! SymbolDictionary.

use std::collections::BTreeSet;
use std::path::Path;

use super::columnar_memtable::ColumnarMemtable;
use super::columnar_segment::ColumnarSegmentReader;

/// Get all distinct tag values for a column from a partition on disk.
///
/// Reads the `.sym` file only — no column data decompression. `kek` is the
/// timeseries segment key the partition was written with, or `None` for a
/// plaintext partition.
pub fn tag_values_from_partition(
    partition_dir: &Path,
    tag_column: &str,
    kek: Option<&nodedb_wal::crypto::WalEncryptionKey>,
) -> Result<Vec<String>, TagAutoError> {
    let dict = ColumnarSegmentReader::read_symbol_dict(partition_dir, tag_column, kek)
        .map_err(|e| TagAutoError::Io(format!("read symbol dict: {e}")))?;

    let mut values = Vec::with_capacity(dict.len());
    for i in 0..dict.len() {
        if let Some(s) = dict.get(i as u32) {
            values.push(s.to_string());
        }
    }
    values.sort();
    Ok(values)
}

/// Get all distinct tag values from an in-memory memtable.
pub fn tag_values_from_memtable(memtable: &ColumnarMemtable, tag_column: &str) -> Vec<String> {
    let schema = memtable.schema();
    let col_idx = schema
        .columns
        .iter()
        .position(|(name, _)| name == tag_column);

    let Some(idx) = col_idx else {
        return Vec::new();
    };

    let Some(dict) = memtable.symbol_dict(idx) else {
        return Vec::new();
    };

    let mut values = Vec::with_capacity(dict.len());
    for i in 0..dict.len() {
        if let Some(s) = dict.get(i as u32) {
            values.push(s.to_string());
        }
    }
    values.sort();
    values
}

/// Merge tag values from multiple sources (partitions + memtable).
///
/// Returns sorted unique values.
pub fn merge_tag_values(sources: &[Vec<String>]) -> Vec<String> {
    let mut merged = BTreeSet::new();
    for source in sources {
        for val in source {
            merged.insert(val.clone());
        }
    }
    merged.into_iter().collect()
}

/// Get tag values with optional prefix filter for autocomplete UIs.
///
/// `prefix` filters to values starting with the given string (case-insensitive).
pub fn tag_values_with_prefix(values: &[String], prefix: &str) -> Vec<String> {
    let prefix_lower = prefix.to_lowercase();
    values
        .iter()
        .filter(|v| v.to_lowercase().starts_with(&prefix_lower))
        .cloned()
        .collect()
}

/// List all tag column names for a collection from the schema.
pub fn tag_column_names(memtable: &ColumnarMemtable) -> Vec<String> {
    use super::columnar_memtable::ColumnType;
    memtable
        .schema()
        .columns
        .iter()
        .filter(|(_, ty)| *ty == ColumnType::Symbol)
        .map(|(name, _)| name.clone())
        .collect()
}

/// Error type for tag autocomplete operations.
#[derive(thiserror::Error, Debug)]
pub enum TagAutoError {
    #[error("tag autocomplete: {0}")]
    Io(String),
}

#[cfg(test)]
#[path = "tag_autocomplete_tests.rs"]
mod tests;
