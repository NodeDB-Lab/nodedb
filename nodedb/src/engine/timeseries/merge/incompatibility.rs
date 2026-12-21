// SPDX-License-Identifier: BUSL-1.1

//! Why a group of timeseries partitions does not combine.

use crate::engine::timeseries::columnar_memtable::ColumnType;

/// Why partitions cannot combine without changing a row.
#[derive(Debug, Clone, thiserror::Error)]
pub enum MergeIncompatibility {
    #[error("no source partitions")]
    NoSources,
    #[error("partition intervals differ: {first_ms} and {other_ms}")]
    IntervalsDiffer { first_ms: u64, other_ms: u64 },
    #[error("a partition schema names no time column")]
    NoTimeColumn,
    #[error("time columns differ: '{first}' and '{other}'")]
    TimeColumnsDiffer { first: String, other: String },
    #[error("column '{column}' is {first:?} in one partition and {other:?} in another")]
    ColumnTypesDiffer {
        column: String,
        first: ColumnType,
        other: ColumnType,
    },
}

#[cfg(test)]
#[path = "incompatibility_tests.rs"]
mod tests;
