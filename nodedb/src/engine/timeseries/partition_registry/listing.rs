// SPDX-License-Identifier: BUSL-1.1

//! One partition as `SHOW PARTITIONS FOR` reports it.
//!
//! The Data Plane core that owns the collection builds the listing from its
//! registry. The Control Plane decodes it into result rows.

use super::entry::PartitionEntry;

/// One queryable partition of a timeseries collection.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PartitionListing {
    /// The partition directory name.
    pub name: String,
    /// The lifecycle state: `Active`, `Sealed` or `Merged`.
    pub state: String,
    /// The earliest row timestamp, in milliseconds.
    pub min_ts: i64,
    /// The latest row timestamp, in milliseconds.
    pub max_ts: i64,
    pub row_count: u64,
    /// The bytes the partition's files take on disk.
    pub size_bytes: u64,
    /// The width of the interval the partition was cut at, in milliseconds.
    /// `0` names a partition of an `UNBOUNDED` collection.
    pub interval_ms: u64,
}

impl PartitionListing {
    /// The listing of `entry`.
    pub fn from_entry(entry: &PartitionEntry) -> Self {
        Self {
            name: entry.dir_name.clone(),
            state: format!("{:?}", entry.meta.state),
            min_ts: entry.meta.min_ts,
            max_ts: entry.meta.max_ts,
            row_count: entry.meta.row_count,
            size_bytes: entry.meta.size_bytes,
            interval_ms: entry.meta.interval_ms,
        }
    }
}

#[cfg(test)]
#[path = "listing_tests.rs"]
mod tests;
