// SPDX-License-Identifier: BUSL-1.1

//! The sparse projection a replayed CRDT delta record rebuilds.
//!
//! The record's header carries the system-time ordinal its live apply
//! stamped. Replay runs the projection under that ordinal, so the version
//! takes the key the live apply wrote. A record whose version the sparse
//! store already holds overwrites that key with the same version.

use nodedb_types::Surrogate;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::control::crdt_materialize::{MergedProjection, MergedRow};
use crate::types::{DatabaseId, TenantId};

/// The row one replayed CRDT delta record projects.
pub(super) struct ReplayedRow<'a> {
    pub(super) document_id: &'a str,
    pub(super) surrogate: Surrogate,
    pub(super) merged: MergedRow,
}

impl CoreLoop {
    /// Project `row` as the live apply of `record` did. Returns `false` when
    /// replay skips the record: its collection name does not resolve, or the
    /// projection did not land. Either is recorded as a replay fault.
    ///
    /// The delta is durable and installed, so a projection that does not
    /// land leaves the CRDT state ahead of the sparse store. A row the delta
    /// deleted re-derives the tombstone its live apply wrote. The record
    /// carries the valid time its live apply stamped, so the rebuilt version
    /// holds the same interval.
    pub(super) fn replay_crdt_projection(
        &mut self,
        record: &nodedb_wal::WalRecord,
        payload: &crate::wal::CrdtDeltaWalPayload,
        database_id: DatabaseId,
        tid: TenantId,
        row: ReplayedRow<'_>,
    ) -> bool {
        let collection = payload.collection.as_str();
        let Some(qualified) = self.replay_qualified(
            "crdt",
            record.header.lsn,
            database_id,
            collection.to_owned(),
        ) else {
            return false;
        };
        let task = Self::replay_task(
            tid,
            database_id,
            crate::types::VShardId::new(record.header.vshard_id),
            nodedb_physical::physical_plan::PhysicalPlan::Crdt(
                nodedb_physical::physical_plan::CrdtOp::ImportSnapshot {
                    tenant_id: tid.as_u64(),
                    collection: qualified,
                    bytes: Vec::new(),
                },
            ),
            Some(crate::types::Lsn::new(record.header.lsn)),
        );
        let outer = self.apply_scope.replicated_ordinal;
        self.apply_scope.replicated_ordinal = record.system_ordinal().or(outer);
        let projected = self.project_merged_row(
            &task,
            &MergedProjection {
                tid: tid.as_u64(),
                collection,
                document_id: row.document_id,
                surrogate: row.surrogate,
                valid_time: payload.valid_time,
            },
            &row.merged,
        );
        self.apply_scope.replicated_ordinal = outer;
        match projected {
            Ok(()) => true,
            Err(error) => {
                self.replay_record_unapplied(
                    "crdt",
                    "projection",
                    record.header.lsn,
                    &error.to_string(),
                );
                false
            }
        }
    }
}
