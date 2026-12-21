// SPDX-License-Identifier: BUSL-1.1

//! File names for one partition's per-column files.
//!
//! A column name has no length bound that fits a path component, so each
//! column file is named by a hash of the name: the first 128 bits of SHA-256,
//! hex-encoded, plus `.col` for the data and `.sym` for a dictionary. The name
//! itself is stored in the partition's `schema.json`. The writer refuses a
//! partition in which two column names hash to one file name.

use nodedb_types::hashed_file_stem;

fn stem(col_name: &str) -> String {
    hashed_file_stem(col_name.as_bytes())
}

/// The data file of column `col_name`: `{hash}.col`.
pub fn column_file_name(col_name: &str) -> String {
    format!("{}.col", stem(col_name))
}

/// The dictionary file of column `col_name`: `{hash}.sym`.
pub fn symbol_file_name(col_name: &str) -> String {
    format!("{}.sym", stem(col_name))
}

#[cfg(test)]
#[path = "file_names_tests.rs"]
mod tests;
