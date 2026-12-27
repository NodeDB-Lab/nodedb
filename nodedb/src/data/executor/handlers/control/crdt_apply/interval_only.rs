// SPDX-License-Identifier: BUSL-1.1

//! Apply an interval-only CRDT sync delta: a valid-time change with no body.
//!
//! The delta carries no Loro operation. The apply reads the row's current
//! body from the CRDT document and projects it as a new version with the
//! delta's valid time. WAL replay projects the same body with the same valid
//! time, so a restart rebuilds the same version. A row that does not exist
//! refuses the delta: it carries no body to create one from.

use tracing::warn;

use nodedb_types::sync::violation::ViolationType;
use nodedb_types::sync::wire::{AckStatus, SyncProvenance};

use crate::bridge::envelope::{ErrorCode, Response, SyncHold};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::fail_stop::FailStopCause;
use crate::data::executor::core_loop::newest_ordinals::collection_vshard;
use crate::data::executor::handlers::control::crdt_materialize::MergedProjection;
use crate::data::executor::task::ExecutionTask;

use super::params::CRDT_INTERVAL_ONLY_ROW_MISSING;

/// Why an interval-only delta projected no version.
enum IntervalOnlyRefusal {
    /// The row is absent from the CRDT document. Terminal.
    RowMissing,
    /// The engine did not open, the row did not decode, or the projection
    /// did not land. Nothing applied.
    Unprojected(crate::Error),
}

impl CoreLoop {
    /// Project `row`'s current body as a new version with `row.valid_time`.
    /// The CRDT document does not change.
    fn project_interval_only(
        &mut self,
        task: &ExecutionTask,
        row: &MergedProjection<'_>,
    ) -> Result<(), IntervalOnlyRefusal> {
        let engine = self
            .get_crdt_engine(task.request.database_id, task.request.tenant_id)
            .map_err(IntervalOnlyRefusal::Unprojected)?;
        let body = Self::encode_crdt_row(engine, row.collection, row.document_id)
            .map_err(IntervalOnlyRefusal::Unprojected)?
            .ok_or(IntervalOnlyRefusal::RowMissing)?;
        self.materialize_synced_document(task, row, &body)
            .map_err(IntervalOnlyRefusal::Unprojected)
    }

    /// The sync-gated apply of an interval-only delta, past the gate's
    /// admission. An applied delta advances the producer mark. A missing row
    /// is a terminal refusal. A projection that did not land holds the mark.
    pub(super) fn apply_crdt_interval_only_gated(
        &mut self,
        task: &ExecutionTask,
        row: &MergedProjection<'_>,
        prov: &SyncProvenance,
        current_hwm: u64,
    ) -> Response {
        if let Err(error) = collection_vshard(task.request.database_id, row.collection) {
            return self.response_error(task, error);
        }
        match self.project_interval_only(task, row) {
            Ok(()) => {
                if let Err(error) = self.note_collection_write(task, row.collection) {
                    self.fail_stop_core(
                        FailStopCause::PostInstallFailed,
                        &format!(
                            "crdt interval-only apply for '{}' failed write note: {error}",
                            row.collection
                        ),
                    );
                    return self.response_error(task, error);
                }
                self.sync_commit(prov);
                self.sync_ack_response(task, AckStatus::Applied, prov.seq)
            }
            Err(IntervalOnlyRefusal::RowMissing) => self.sync_reject_response(
                task,
                ViolationType::ConstraintViolation {
                    detail: format!(
                        "{CRDT_INTERVAL_ONLY_ROW_MISSING}: an interval-only delta for {}/{} \
                         names a row that does not exist; nothing was applied",
                        row.collection, row.document_id
                    ),
                },
                prov,
            ),
            Err(IntervalOnlyRefusal::Unprojected(error)) => {
                warn!(
                    core = self.core_id,
                    collection = %row.collection,
                    document_id = %row.document_id,
                    %error,
                    "crdt interval-only apply refused: its row did not project; nothing \
                     applied, high-water-mark held"
                );
                self.response_error(
                    task,
                    ErrorCode::SyncNotApplied {
                        hold: SyncHold::Gap { expected: prov.seq },
                        applied_seq: current_hwm,
                    },
                )
            }
        }
    }
}
