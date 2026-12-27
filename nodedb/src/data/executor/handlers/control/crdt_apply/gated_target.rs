// SPDX-License-Identifier: BUSL-1.1

//! The target check of a sync-gated delta: the one bound document it writes.

use nodedb_types::Surrogate;
use nodedb_types::sync::violation::ViolationType;
use nodedb_types::sync::wire::SyncProvenance;

use crate::bridge::envelope::Response;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;

impl CoreLoop {
    /// The refusal of a sync delta that names no bound document, `None` for
    /// one that does.
    pub(super) fn refuse_unbound_sync_delta(
        &mut self,
        task: &ExecutionTask,
        collection: &str,
        document_id: &str,
        surrogate: Surrogate,
        prov: &SyncProvenance,
    ) -> Option<Response> {
        // A delta must name the one document it writes. With no target the
        // engine admits rows of any document and installs them before the
        // write set is known, so the refusal comes before any state change.
        if document_id.is_empty() {
            return Some(self.sync_reject_response(
                task,
                ViolationType::ConstraintViolation {
                    detail: format!(
                        "a CRDT sync delta into {collection} must name the one document its \
                         delta writes; nothing was applied"
                    ),
                },
                prov,
            ));
        }
        // A delta names a bound document. One carrying `Surrogate::ZERO` is
        // refused before any state change.
        if surrogate == Surrogate::ZERO {
            return Some(self.sync_reject_response(
                task,
                ViolationType::ConstraintViolation {
                    detail: format!(
                        "a CRDT sync delta into {collection} carries no surrogate; nothing was \
                         applied"
                    ),
                },
                prov,
            ));
        }
        None
    }
}
