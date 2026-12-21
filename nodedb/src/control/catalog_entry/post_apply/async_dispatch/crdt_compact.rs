// SPDX-License-Identifier: BUSL-1.1

//! Post-apply for the COMPACT HISTORY catalog entry.
//!
//! `CompactHistory` deletes the checkpoint rows on every node and
//! dispatches `CrdtOp::CompactAtVersion` to every core on that node. The
//! compaction discards durable oplog entries, so a node that skips it keeps a
//! history its peers reclaimed and answers an old-version read differently.
//!
//! The entry carries `target_version_json` because apply removes the
//! checkpoint row that holds the version vector. This module reads the target
//! from the entry, never from the catalog.
//!
//! Apply records the owed compaction in `_system.pending_history_compaction`.
//! A core answers `Ok` only after it compacted and published a CRDT
//! checkpoint, so the row is removed once every core answered `Ok`. A failed
//! fan-out keeps the row, and the retry worker and the boot drain re-drive
//! it. The row is the durable owner of the retry, so a failure never stops
//! the apply batch.
//!
//! The COMPACT HISTORY handler calls [`compact_async`] directly on a single
//! node, where no applier runs and the post-apply lane never fires.

use tracing::warn;

use crate::bridge::envelope::PhysicalPlan;
use crate::control::state::SharedState;
use crate::types::DatabaseId;
use nodedb_physical::physical_plan::CrdtOp;

use super::core_fanout::{CoreFanout, dispatch_to_every_core};

/// Build the compaction plan every node runs against its own oplog.
fn compact_plan(database_id: u64, collection: &str, target_version_json: String) -> PhysicalPlan {
    PhysicalPlan::Crdt(CrdtOp::CompactAtVersion {
        collection: nodedb_types::QualifiedCollection::new(
            DatabaseId::new(database_id),
            collection,
        ),
        target_version_json,
    })
}

/// Compact this node's oplog to the committed target on every core, then
/// remove the owed-compaction row.
///
/// On a failed fan-out the row stays with the attempt recorded, and the
/// error is returned. Every failure files a `Capture`.
pub async fn compact_async(
    database_id: u64,
    tenant_id: u64,
    collection: &str,
    target_version_json: &str,
    shared: &SharedState,
) -> crate::Result<()> {
    let plan = compact_plan(database_id, collection, target_version_json.to_string());
    let target = CoreFanout {
        database_id,
        tenant_id,
        collection,
        what: "history compaction",
        detail: "",
    };
    let catalog = shared.credentials.catalog();

    if let Err(error) = dispatch_to_every_core(shared, &target, &plan).await {
        crate::diag::history_compaction_not_applied(
            &error,
            "compact_dispatch",
            database_id,
            tenant_id,
            collection,
        );
        if let Err(record_error) = catalog.record_pending_history_compaction_attempt(
            database_id,
            tenant_id,
            collection,
            target_version_json,
            &error.to_string(),
        ) {
            warn!(
                collection,
                tenant = tenant_id,
                error = %record_error,
                "history compaction: failed to record the attempt on the owed row"
            );
        }
        return Err(error);
    }

    catalog
        .remove_pending_history_compaction(database_id, tenant_id, collection, target_version_json)
        .inspect_err(|error| {
            crate::diag::history_compaction_not_applied(
                error,
                "compact_row_remove",
                database_id,
                tenant_id,
                collection,
            );
        })
}

/// Re-drive every owed compaction on this node, and return how many are
/// still owed after the pass.
///
/// A row that failed keeps its place for the next pass. `Err` means the
/// owed rows were not readable.
pub async fn drain_pending_compactions(shared: &SharedState) -> crate::Result<usize> {
    let owed = shared
        .credentials
        .catalog()
        .load_pending_history_compactions()?;
    let mut still_owed = 0usize;
    for row in owed {
        if let Err(error) = compact_async(
            row.database_id,
            row.tenant_id,
            &row.collection,
            &row.target_version_json,
            shared,
        )
        .await
        {
            warn!(
                collection = %row.collection,
                tenant = row.tenant_id,
                attempts = row.attempts.saturating_add(1),
                error = %error,
                "history compaction still owed; the next pass retries it"
            );
            still_owed += 1;
        }
    }
    Ok(still_owed)
}

#[cfg(test)]
#[path = "crdt_compact_tests.rs"]
mod tests;
