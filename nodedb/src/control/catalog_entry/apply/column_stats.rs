// SPDX-License-Identifier: BUSL-1.1

//! Apply ANALYZE column-statistics rows to `SystemCatalog` redb.
//!
//! Writes only. ANALYZE scans every vShard, so the numbers describe the whole
//! collection and each node stores the same figures. Apply runs the
//! unvalidated catalog path: a rejection here diverges a follower from a
//! statement the leader already accepted.
//!
//! One entry carries a collection's whole column set and lands in one
//! transaction. A planner reads every column or none.

use crate::control::security::catalog::column_stats::StoredColumnStats;
use crate::control::security::catalog::{SystemCatalog, catalog_err};

/// Apply a `PutColumnStats` entry. A re-delivery rewrites the same rows.
pub fn put_rows(rows: &[StoredColumnStats], catalog: &SystemCatalog) -> crate::Result<()> {
    catalog.put_column_stats_batch(rows).map_err(|e| {
        let collection = rows.first().map_or("", |r| r.collection.as_str());
        catalog_err(
            &format!("put_column_stats '{collection}' ({} rows)", rows.len()),
            e,
        )
    })
}

#[cfg(test)]
#[path = "column_stats_tests.rs"]
mod tests;
