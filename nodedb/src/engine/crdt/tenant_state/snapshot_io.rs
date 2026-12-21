// SPDX-License-Identifier: BUSL-1.1

//! Snapshot export and import for a tenant's per-collection CRDT state.

use super::core::{TenantCrdtEngine, loro_root};

impl TenantCrdtEngine {
    /// Export one collection's CRDT state as binary snapshot bytes.
    ///
    /// Returns `None` when the collection has no local state.
    pub fn export_snapshot_bytes(&self, collection: &str) -> crate::Result<Option<Vec<u8>>> {
        match self.collections.get(collection) {
            Some(state) => state
                .export_snapshot()
                .map(Some)
                .map_err(crate::Error::Crdt),
            None => Ok(None),
        }
    }

    /// Export every collection's snapshot as `(collection, bytes)` pairs.
    pub fn export_all_snapshots(&self) -> crate::Result<Vec<(String, Vec<u8>)>> {
        let mut out = Vec::with_capacity(self.collections.len());
        for (collection, state) in &self.collections {
            let bytes = state.export_snapshot().map_err(crate::Error::Crdt)?;
            out.push((collection.clone(), bytes));
        }
        Ok(out)
    }

    /// Read a single document's CRDT snapshot bytes. `None` when the collection
    /// or row is absent.
    pub fn read_snapshot(&self, collection: &str, row_id: &str) -> crate::Result<Option<Vec<u8>>> {
        match self.collections.get(collection) {
            Some(state) => state
                .export_row_snapshot(loro_root(collection), row_id)
                .map_err(crate::Error::Crdt),
            None => Ok(None),
        }
    }

    /// Generate a non-mutating Loro delta merging `source_id` into `target_id`.
    /// Returns `None` when the collection or `source_id` is absent.
    pub fn preview_merge_document(
        &self,
        collection: &str,
        source_id: &str,
        target_id: &str,
    ) -> crate::Result<Option<Vec<u8>>> {
        match self.collections.get(collection) {
            Some(state) => state
                .preview_merge_document(loro_root(collection), source_id, target_id)
                .map_err(crate::Error::Crdt),
            None => Ok(None),
        }
    }

    /// Import a full CRDT snapshot for a single collection (snapshot restore).
    ///
    /// Routes through the validated apply path so a restored snapshot is held
    /// to the same constraints as any peer delta: a violating row is rejected
    /// rather than silently trusted. Fails when the blob's operations cannot be
    /// fully applied — a restore that left operations causally pending has NOT
    /// restored the collection, and reporting success would leave the caller
    /// unable to tell a complete restore from a partial one.
    ///
    /// The bytes are a snapshot this node or its backup exported, so they
    /// import without the peer byte and operation ceilings
    /// ([`super::ApplyTarget::Collection`]).
    pub fn import_snapshot_bytes(
        &mut self,
        collection: &str,
        bytes: &[u8],
        crs: &nodedb_crs::CrsContext<'_>,
    ) -> crate::Result<()> {
        match self.apply_committed_delta_validated(
            collection,
            bytes,
            super::ApplyTarget::Collection,
            0,
            crs,
        ) {
            super::ValidatedApplyOutcome::Clean { .. } => Ok(()),
            super::ValidatedApplyOutcome::Rejected(reason) => Err(crate::Error::Crdt(
                nodedb_crdt::CrdtError::ConstraintViolation {
                    constraint: "snapshot import".into(),
                    collection: collection.into(),
                    detail: reason.to_string(),
                },
            )),
            // The DLQ refusal is the error: nothing applied and nothing
            // records the snapshot.
            super::ValidatedApplyOutcome::DeadLetterRefused { error, .. } => {
                Err(crate::Error::Crdt(error))
            }
            // The caller's bytes do not decode as a snapshot.
            super::ValidatedApplyOutcome::Malformed => Err(crate::Error::Crdt(
                nodedb_crdt::CrdtError::ImportMalformed {
                    detail: "the bytes do not decode as a snapshot".into(),
                },
            )),
            // A row the snapshot writes holds a value no reader can decode.
            super::ValidatedApplyOutcome::UndecodableValue { error } => {
                Err(crate::Error::Crdt(error))
            }
            super::ValidatedApplyOutcome::PendingDependencies => Err(crate::Error::Crdt(
                nodedb_crdt::CrdtError::DeltaApplyFailed(
                    "snapshot import left operations causally pending".into(),
                ),
            )),
            super::ValidatedApplyOutcome::CandidateUnavailable { error } => Err(
                crate::Error::Crdt(nodedb_crdt::CrdtError::DeltaApplyFailed(format!(
                    "no apply candidate for collection {collection}: {error}; nothing was \
                     imported"
                ))),
            ),
        }
    }
}

#[cfg(test)]
#[path = "snapshot_io_tests.rs"]
mod tests;
