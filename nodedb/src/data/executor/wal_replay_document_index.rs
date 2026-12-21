// SPDX-License-Identifier: BUSL-1.1

//! Restart replay of the document secondary-index records
//! (`DocumentIndexBuild` / `DocumentIndexRetire`).
//!
//! The document arm hands each record here at its place in LSN order. A
//! build adds its owner to the path in the maintained set and writes the
//! entries the live build wrote. A purge removes its owner, and every entry
//! of the field when no owner is left, so a later build of the same field
//! starts from no entry. Both are idempotent: a second run leaves the same
//! set and the same keys.
//!
//! Each record carries the fence of the descriptor its step derives from.
//! Replay judges it against the set's fences exactly as the live apply did,
//! so a step the live core found stale changes nothing at replay either.
//!
//! Row writes replayed after a record maintain the paths the set holds at
//! that point. A row replayed above a purge writes no entry for the purged
//! path.
//!
//! A replayed build judges no UNIQUE duplicate. The live build judged the
//! rows at this position. A build it refused carries an abort marker, and
//! replay never sees its record. Stores that already hold writes above the
//! record hold a duplicate only after a later purge of the index. That purge
//! replays after this build and removes the entries it writes.

use nodedb_wal::WalRecord;
use nodedb_wal::record::RecordType;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::document::index_maintenance::BackfillIndexParams;
use crate::types::{DatabaseId, VShardId, core_for_vshard};
use crate::wal::{DocumentIndexBuildRecord, DocumentIndexRetireRecord};

impl CoreLoop {
    /// Replay `record` when it is a document index record. Returns `false`
    /// for every other record type, which the caller replays. A record
    /// another core owns, or one a tombstone covers, is skipped.
    pub(in crate::data::executor) fn replay_document_index_step(
        &mut self,
        record: &WalRecord,
        record_type: Option<RecordType>,
        num_cores: usize,
        tombstones: &nodedb_wal::TombstoneSet,
    ) -> bool {
        let is_build = record_type == Some(RecordType::DocumentIndexBuild);
        let is_retire = record_type == Some(RecordType::DocumentIndexRetire);
        if !is_build && !is_retire {
            return false;
        }
        let owner = core_for_vshard(VShardId::new(record.header.vshard_id), num_cores);
        // A committed redo carries no index step. Left unclaimed, the
        // validate pass refuses a redo that does.
        if owner != self.core_id || self.applying_committed_redo() {
            return true;
        }
        if is_build {
            self.replay_index_build(record, tombstones);
        } else {
            self.replay_index_retire(record, tombstones);
        }
        true
    }

    fn replay_index_build(&mut self, record: &WalRecord, tombstones: &nodedb_wal::TombstoneSet) {
        let lsn = record.header.lsn;
        let tenant_id = record.header.tenant_id;
        let database_id = record.header.database_id;
        let build = match DocumentIndexBuildRecord::from_bytes(&record.payload) {
            Ok(build) => build,
            Err(error) => {
                self.replay_record_unapplied("document", "index_build", lsn, &error.to_string());
                return;
            }
        };
        if tombstones.is_tombstoned(database_id, tenant_id, &build.collection, lsn) {
            return;
        }
        let built = self.backfill_document_index(
            DatabaseId::new(database_id),
            BackfillIndexParams {
                tid: tenant_id,
                collection: &build.collection,
                path: &build.path,
                is_array: build.is_array,
                unique: build.unique,
                // See the module doc: the live build judged UNIQUE here.
                judge_unique: false,
                case_insensitive: build.case_insensitive,
                predicate: build.predicate.as_deref(),
                owner: &build.owner,
                fence: build.fence,
            },
        );
        if let Err(error) = built {
            self.replay_record_unapplied(
                "document",
                "index_build",
                lsn,
                &format!(
                    "index build of '{}' on '{}': {error}",
                    build.path, build.collection
                ),
            );
        }
    }

    fn replay_index_retire(&mut self, record: &WalRecord, tombstones: &nodedb_wal::TombstoneSet) {
        let lsn = record.header.lsn;
        let tenant_id = record.header.tenant_id;
        let database_id = record.header.database_id;
        let retire = match DocumentIndexRetireRecord::from_bytes(&record.payload) {
            Ok(retire) => retire,
            Err(error) => {
                self.replay_record_unapplied("document", "index_retire", lsn, &error.to_string());
                return;
            }
        };
        if tombstones.is_tombstoned(database_id, tenant_id, &retire.collection, lsn) {
            return;
        }
        let purged = self.purge_document_index_field(
            database_id,
            tenant_id,
            &retire.collection,
            &retire.field,
            &retire.owner,
            retire.fence,
        );
        if let Err(error) = purged {
            self.replay_record_unapplied(
                "document",
                "index_retire",
                lsn,
                &format!(
                    "index purge of '{}' on '{}': {error}",
                    retire.field, retire.collection
                ),
            );
        }
    }
}

#[cfg(test)]
#[path = "wal_replay_document_index_tests.rs"]
mod tests;
