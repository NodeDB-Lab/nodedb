// SPDX-License-Identifier: BUSL-1.1

//! Apply version-history checkpoint entries to `SystemCatalog` redb.
//!
//! Writes only. The leader reports the duplicate and the missing checkpoint
//! before proposing, so apply runs the unvalidated catalog path: a rejection
//! here diverges a follower from a statement the leader already accepted.

use crate::control::security::catalog::types::{CheckpointDoc, CheckpointRecord};
use crate::control::security::catalog::{
    StoredCompactionPoint, StoredPendingHistoryCompaction, SystemCatalog, catalog_err,
};

/// Apply a `PutCheckpoint` entry. A re-delivery rewrites the same row.
pub fn put(record: &CheckpointRecord, catalog: &SystemCatalog) -> crate::Result<()> {
    catalog
        .put_checkpoint(record)
        .map_err(|e| catalog_err(&format!("put_checkpoint '{}'", record.checkpoint_name), e))
}

/// Apply a `DeleteCheckpoint` entry.
///
/// A missing row is not an error: the entry is idempotent under replay.
pub fn delete(
    doc: CheckpointDoc<'_>,
    checkpoint_name: &str,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    catalog
        .delete_checkpoint(doc, checkpoint_name)
        .map_err(|e| catalog_err(&format!("delete_checkpoint '{checkpoint_name}'"), e))
        .map(|_| ())
}

/// Apply the range delete `CompactHistory` carries.
///
/// The boundary is exclusive, so a checkpoint stamped exactly at
/// `before_timestamp` survives on every node.
pub fn delete_before(
    doc: CheckpointDoc<'_>,
    before_timestamp: u64,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    catalog
        .delete_checkpoints_before(doc, before_timestamp)
        .map_err(|e| {
            catalog_err(
                &format!(
                    "delete_checkpoints_before '{}/{}'",
                    doc.collection, doc.doc_id
                ),
                e,
            )
        })
        .map(|_| ())
}

/// Apply a `CompactHistory` entry: record the collection's compaction point
/// and the owed oplog compaction, then delete the checkpoint rows below the
/// boundary.
///
/// The compaction point is replicated, so a node that installs a metadata
/// image learns every compaction the image covers. The owed row is
/// node-local. It is written before the checkpoint delete and removed by
/// post-apply once every local core compacted durably. A crash between
/// apply and that removal leaves the row for the boot drain.
pub fn compact_history(
    doc: CheckpointDoc<'_>,
    before_timestamp: u64,
    target_version_json: &str,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    catalog.put_compaction_point(&StoredCompactionPoint {
        database_id: doc.database_id,
        tenant_id: doc.tenant_id,
        collection: doc.collection.to_string(),
        target_version_json: target_version_json.to_string(),
    })?;
    catalog.enqueue_pending_history_compaction(&StoredPendingHistoryCompaction {
        database_id: doc.database_id,
        tenant_id: doc.tenant_id,
        collection: doc.collection.to_string(),
        target_version_json: target_version_json.to_string(),
        last_error: String::new(),
        attempts: 0,
    })?;
    delete_before(doc, before_timestamp, catalog)
}

#[cfg(test)]
#[path = "checkpoint_tests.rs"]
mod tests;
