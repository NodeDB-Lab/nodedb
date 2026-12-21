// SPDX-License-Identifier: BUSL-1.1

//! WAL replay arm for a TRUNCATE share's edge cut.
//!
//! A `GraphEdgeCut` sub-record names an edge collection and the ordinal of
//! the TRUNCATE's Calvin transaction. Its install records the cut, and every
//! read then hides the collection's versions applied below it. It reads no
//! stored edge, so the install gives the same state whatever this core
//! applied before or after it: a core that holds several vShards, or both
//! homes of an edge, reaches the state every other replica does.
//!
//! Every share of one TRUNCATE on this core records the same cut. The first
//! install records it, and the rest change nothing. Re-applying the record
//! on restart changes nothing either.
//!
//! The install brings the CSR along for each edge whose current state the
//! cut changed. It emits no per-edge change event, and replay rebuilds none.

use nodedb_wal::WalRecord;

use super::core_loop::CoreLoop;
use super::handlers::transaction::undo::UndoEntry;
use super::handlers::transaction::undo::edge_cut::EdgeCutUndo;
use crate::types::{DatabaseId, TenantId};

impl CoreLoop {
    /// Install one journalled edge cut. Returns whether it applied. A cut
    /// that does not decode, or whose install fails, is a committed effect
    /// replay cannot apply.
    pub(super) fn replay_edge_cut(
        &mut self,
        record: &WalRecord,
        tombstones: &nodedb_wal::TombstoneSet,
    ) -> bool {
        let record_lsn = record.header.lsn;
        let cut = match zerompk::from_msgpack::<crate::wal::EdgeCutRedo>(&record.payload) {
            Ok(cut) => cut,
            Err(e) => {
                self.replay_record_unapplied(
                    "graph",
                    "edge_cut_decode",
                    record_lsn,
                    &format!("edge cut does not decode: {e}"),
                );
                return false;
            }
        };
        let database_id = record.header.database_id;
        let tid = record.header.tenant_id;
        if tombstones.is_tombstoned(database_id, tid, &cut.collection, record_lsn) {
            return false;
        }
        if self.claim_for_validation() {
            return false;
        }
        let install = match self.edge_store.install_edge_cut(
            DatabaseId::new(database_id),
            TenantId::new(tid),
            &cut.collection,
            cut.cut,
        ) {
            Ok(install) => install,
            Err(e) => {
                self.replay_record_unapplied(
                    "graph",
                    "edge_cut_install",
                    record_lsn,
                    &format!(
                        "edge cut of '{}' at {} failed: {e}",
                        cut.collection, cut.cut
                    ),
                );
                return false;
            }
        };
        // A historical CSR at or above the cut read the versions it hides.
        self.historical_csr.invalidate_collection(
            DatabaseId::new(database_id),
            TenantId::new(tid),
            &cut.collection,
        );
        let flips = install.flips.clone();
        // The undo is recorded once the store holds the cut, and before the
        // CSR follows it, so a rollback removes the cut even when a CSR
        // update below fails.
        if self.recording_redo_undo() {
            self.record_redo_undo([UndoEntry::EdgeCut(Box::new(EdgeCutUndo {
                database_id,
                tid,
                install,
            }))]);
        }
        for flip in &flips {
            if let Err(e) = self.mirror_edge_csr(
                database_id,
                tid,
                (&flip.src, &flip.label, &flip.dst, &flip.edge_id),
                &cut.collection,
                flip.after.as_deref(),
            ) {
                self.replay_record_unapplied(
                    "graph",
                    "edge_cut_csr",
                    record_lsn,
                    &format!(
                        "CSR edge {} {}-[{}]->{} after the cut at {}: {e}",
                        cut.collection, flip.src, flip.label, flip.dst, cut.cut
                    ),
                );
                return false;
            }
        }
        if !flips.is_empty() {
            self.checkpoint_coordinator
                .mark_dirty("sparse", flips.len());
        }
        true
    }
}

#[cfg(test)]
#[path = "wal_replay_redo_graph_cut_tests.rs"]
mod tests;
