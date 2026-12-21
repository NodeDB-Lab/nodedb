// SPDX-License-Identifier: BUSL-1.1

//! Timeseries engine reclaim — remove per-collection partition
//! directories.
//!
//! Partition layout (see `dispatch/meta_retention/handlers.rs` and
//! `engine/timeseries/partition_registry.rs`):
//! `{data_dir}/ts/{database_id}/{tenant_id}/{collection}/<partition-N>/...`.
//! The directory is scoped by database + tenant, so reclaim removes only
//! the requested collection's partitions for the owning (db, tenant).

use std::path::Path;

use tracing::debug;

use super::{ReclaimError, ReclaimStats, Result};
use crate::data::executor::handlers::timeseries::paths::ts_collection_dir;

/// Recursively remove the partition directory for `collection`.
/// Returns the total bytes freed across every regular file below it.
/// Idempotent: a missing directory counts as zero.
pub fn reclaim_timeseries_partitions(
    data_dir: &Path,
    database_id: u64,
    tenant_id: u64,
    collection: &str,
) -> Result<ReclaimStats> {
    let partition_dir = ts_collection_dir(data_dir, database_id, tenant_id, collection);
    let mut stats = ReclaimStats::default();
    tally_tree(&partition_dir, &mut stats);

    match std::fs::remove_dir_all(&partition_dir) {
        Ok(()) => {}
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => {
            return Ok(ReclaimStats::default());
        }
        Err(source) => {
            return Err(ReclaimError::Io {
                operation: "remove timeseries partition directory",
                path: partition_dir,
                source,
            });
        }
    }
    debug!(
        dir = %partition_dir.display(),
        files = stats.files_unlinked,
        bytes = stats.bytes_freed,
        "timeseries reclaim: partition directory removed"
    );
    Ok(stats)
}

/// Walk the tree rooted at `root`, accumulating file count and byte
/// size into `stats`. Non-fatal on errors (partial tallies are OK).
fn tally_tree(root: &Path, stats: &mut ReclaimStats) {
    let entries = match std::fs::read_dir(root) {
        Ok(e) => e,
        Err(_) => return,
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let ft = match entry.file_type() {
            Ok(f) => f,
            Err(_) => continue,
        };
        if ft.is_dir() {
            tally_tree(&path, stats);
        } else if ft.is_file() {
            let size = entry.metadata().map(|m| m.len()).unwrap_or(0);
            stats.files_unlinked = stats.files_unlinked.saturating_add(1);
            stats.bytes_freed = stats.bytes_freed.saturating_add(size);
        }
    }
}

#[cfg(test)]
#[path = "timeseries_tests.rs"]
mod tests;
