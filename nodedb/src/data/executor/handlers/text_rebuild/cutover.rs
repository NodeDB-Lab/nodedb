// SPDX-License-Identifier: BUSL-1.1

//! The journal replay of a full-text cutover.
//!
//! The cutover copies the rebuilt rows of every document but the ones
//! written during the last pass. Each of those derives again here, inside
//! the cutover transaction, from what the live database holds at cutover,
//! through [`rederive_doc`].

use redb::WriteTransaction;

use nodedb_types::{StorageKey, Surrogate};

use super::rederive::{DocRef, rederive_doc};
use super::replay::{ReplayTarget, TextVersion, replay_version_into};
use crate::data::executor::core_loop::CoreLoop;

impl CoreLoop {
    /// Derive each document of `touched` again into the live index inside
    /// `txn`, from its live versions or, with none, its live frames.
    pub(in crate::data::executor) fn replay_journaled_text(
        &self,
        txn: &WriteTransaction,
        database_id: u64,
        tid: u64,
        collection: &str,
        touched: &[u32],
    ) -> crate::Result<()> {
        let target = self.live_replay_target(database_id, tid, collection);
        if self.is_non_sparse_collection(database_id, tid, collection) {
            let engine_target = ReplayTarget {
                config: None,
                ..target
            };
            for &raw in touched {
                let surrogate = Surrogate::new(raw);
                let body = self.engine_row_body_at(
                    database_id,
                    tid,
                    collection,
                    &StorageKey::for_surrogate(surrogate),
                    None,
                )?;
                replay_version_into(
                    engine_target,
                    txn,
                    TextVersion {
                        database_id,
                        tid,
                        collection,
                        surrogate,
                        ordinal: 0,
                        body: body.as_deref(),
                    },
                )?;
            }
            return Ok(());
        }
        for &raw in touched {
            rederive_doc(
                txn,
                target,
                txn,
                DocRef {
                    database_id,
                    tid,
                    collection,
                    surrogate: Surrogate::new(raw),
                },
            )?;
        }
        Ok(())
    }
}
