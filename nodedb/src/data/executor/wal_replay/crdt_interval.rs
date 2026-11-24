// SPDX-License-Identifier: BUSL-1.1

//! Replay of an interval-only CRDT delta record.
//!
//! The record carries no Loro operation, so replay imports nothing. Replay
//! runs in LSN order, so the row's body at the record is the body its live
//! apply projected. The caller projects that body with the record's valid
//! time, as the live apply did.

use tracing::debug;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::control::crdt_materialize::MergedRow;
use crate::types::{DatabaseId, TenantId};

impl CoreLoop {
    /// The row an interval-only record re-projects, or `None` when replay
    /// skips the record.
    ///
    /// A missing row was refused terminally by the live apply, which advanced
    /// the sender's mark. Replay advances it the same way. An engine that does
    /// not open or a row that does not decode is a replay fault.
    pub(super) fn replay_interval_only_row(
        &mut self,
        payload: &crate::wal::CrdtDeltaWalPayload,
        lsn: u64,
        database_id: DatabaseId,
        tid: TenantId,
        document_id: &str,
    ) -> Option<MergedRow> {
        let collection = payload.collection.as_str();
        let encoded = match self.get_crdt_engine(database_id, tid) {
            Ok(engine) => Self::encode_crdt_row(engine, collection, document_id),
            Err(error) => Err(error),
        };
        match encoded {
            Ok(Some(body)) => Some(MergedRow::Present(body)),
            Ok(None) => {
                if let Some(provenance) = payload.provenance.as_ref() {
                    self.sync_commit(provenance);
                }
                debug!(
                    core = self.core_id,
                    tenant = tid.as_u64(),
                    %collection,
                    %document_id,
                    lsn,
                    "replay skips an interval-only delta its live apply refused for a missing row"
                );
                None
            }
            Err(error) => {
                self.replay_record_unapplied("crdt", "interval_only_row", lsn, &error.to_string());
                None
            }
        }
    }
}
