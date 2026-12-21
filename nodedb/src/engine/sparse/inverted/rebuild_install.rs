// SPDX-License-Identifier: BUSL-1.1

//! The on-core half of a collection rebuild: the atomic cutover.
//!
//! One redb write transaction on the live database:
//!
//! 1. drops every indexed row of the collection, keeping its analyzer,
//!    language and fuzzy rows and its synced text,
//! 2. copies the scratch database's rows of the collection in, leaving out
//!    every document the journal noted,
//! 3. purges the copied text history at the highest horizon a history
//!    purge applied during the rebuild,
//! 4. hands each noted document to the caller's replay, which derives it
//!    again from its live versions and frames in the same transaction. A
//!    frame write notes its document even when it indexes nothing.
//!
//! Readers see the transaction's state before or after the commit, never a
//! mix.
//!
//! A pass whose journal passed its bound does not cut over. The install
//! hands it back as a catch-up round: see `rebuild_round`.

use nodedb_fts::history;
use redb::{ReadableDatabase as _, WriteTransaction};

use super::core::InvertedIndex;
use super::errors::inverted_err;
use super::rebuild_round::PassEnd;
use super::rebuild_snapshot::{FtsCatchUp, FtsRebuilt};
use crate::engine::sparse::btree::storage_bytes::SPARSE_COUNTER;
use crate::engine::sparse::fts_redb::backend::RedbHistoryTxn;
use crate::engine::sparse::fts_redb::backend::rebuild_copy::{
    CollectionCopy, copy_collection_rows,
};
use crate::engine::storage_bytes::StorageDelta;

/// Why a cutover left the live index as it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum FtsRebuildRefusal {
    /// The journal of this rebuild is gone: it was aborted, or a newer
    /// rebuild of the collection replaced it.
    #[error("the rebuild's journal is closed; a newer rebuild or an abort replaced it")]
    Superseded,
    /// The collection or its tenant was purged during the rebuild.
    #[error("the collection was purged during the rebuild")]
    Purged,
    /// Writes still passed the journal bound after every catch-up round.
    #[error(
        "writes outpaced the rebuild: {docs_per_sec} distinct documents per second \
         were written after {rounds} catch-up rounds; run the rebuild again at a lower \
         write rate"
    )]
    WritesOutpaceRebuild { rounds: u32, docs_per_sec: u64 },
}

/// What a cutover did.
#[derive(Debug)]
pub enum FtsInstallOutcome {
    /// The rebuilt rows are live.
    Installed {
        /// Documents written during the rebuild and replayed.
        replayed: usize,
    },
    /// More documents were written during the pass than the cutover
    /// replays on the core. The live index is unchanged. A catch-up round
    /// derives them off the core, then installs again.
    CatchUp(Box<FtsCatchUp>),
    /// The live index is unchanged.
    Refused(FtsRebuildRefusal),
}

/// Re-derives the documents the journal noted, inside the cutover
/// transaction. Gets the noted surrogates in ascending order.
pub type JournalReplay<'r> = dyn FnMut(&WriteTransaction, &[u32]) -> crate::Result<()> + 'r;

impl InvertedIndex {
    /// Install `rebuilt` over the live rows of its collection, with every
    /// document the journal noted replayed by `replay`, in one transaction.
    ///
    /// Closes the journal in every case but a catch-up round, which keeps
    /// it recording. A catch-up, a refusal or an error leaves the live
    /// index as it is.
    pub fn install_rebuild(
        &self,
        rebuilt: FtsRebuilt,
        replay: &mut JournalReplay<'_>,
    ) -> crate::Result<FtsInstallOutcome> {
        let journal = match self.end_rebuild_pass(rebuilt.token)? {
            PassEnd::Gone => {
                return Ok(FtsInstallOutcome::Refused(FtsRebuildRefusal::Superseded));
            }
            PassEnd::Purged => return Ok(FtsInstallOutcome::Refused(FtsRebuildRefusal::Purged)),
            PassEnd::Outpaced {
                rounds,
                docs_per_sec,
            } => {
                return Ok(FtsInstallOutcome::Refused(
                    FtsRebuildRefusal::WritesOutpaceRebuild {
                        rounds,
                        docs_per_sec,
                    },
                ));
            }
            PassEnd::CatchUp { ticket, touched } => {
                return Ok(FtsInstallOutcome::CatchUp(Box::new(FtsCatchUp {
                    ticket,
                    previous: rebuilt,
                    touched,
                })));
            }
            PassEnd::CutOver(journal) => journal,
        };
        let skip = journal.touched;
        // A bitmap iterates in ascending order.
        let touched: Vec<u32> = skip.iter().collect();

        let (db, tid, collection) = (rebuilt.database_id, rebuilt.tid, &rebuilt.collection);
        let backend = self.inner.backend();
        let scratch = rebuilt
            .scratch
            .begin_read()
            .map_err(|e| inverted_err("rebuild scratch read txn", e))?;
        let txn = backend
            .db()
            .begin_write()
            .map_err(|e| inverted_err("rebuild cutover txn", e))?;

        let mut delta = StorageDelta::default();
        backend.clear_collection_data_in_txn(&txn, db, tid, collection, &mut delta)?;
        copy_collection_rows(
            &scratch,
            &txn,
            CollectionCopy {
                database_id: db,
                tid,
                collection,
                skip: &skip,
                on_row: &|| Ok(()),
            },
            &mut delta,
        )?;
        if let Some(horizon) = journal.purged_below {
            // A text-history purge ran during the rebuild. The snapshot
            // still held the versions it dropped.
            let horizon_of = |d: u64, t: u64, c: &str| {
                (d == db && t == tid && c == collection.as_str()).then_some(horizon)
            };
            let mut store = RedbHistoryTxn::new(&txn, &mut delta);
            history::purge_below(&mut store, &horizon_of)?;
        }
        delta.apply(&txn, SPARSE_COUNTER)?;
        replay(&txn, &touched)?;

        txn.commit()
            .map_err(|e| inverted_err("rebuild cutover commit", e))?;
        self.inner.memtable().drain_collection(db, tid, collection);
        backend.release_collection_segments(db, tid, collection);
        Ok(FtsInstallOutcome::Installed {
            replayed: touched.len(),
        })
    }
}

#[cfg(test)]
#[path = "rebuild_install_tests.rs"]
mod tests;
