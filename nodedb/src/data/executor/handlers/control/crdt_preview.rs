// SPDX-License-Identifier: BUSL-1.1

//! Read-only bounded CRDT delta preview handler.

use nodedb_types::CrdtPreviewResult;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;

impl CoreLoop {
    /// Preview a delta without creating tenant or collection state and without
    /// touching HWM, DLQ, checkpoints, sparse storage, or WAL state.
    ///
    /// An `interval_only` write imports nothing. Its images are the row as it
    /// is, and a missing row refuses it before anything is proposed.
    pub(in crate::data::executor) fn execute_crdt_preview_apply(
        &mut self,
        task: &ExecutionTask,
        collection: &str,
        document_id: &str,
        delta: &[u8],
        interval_only: bool,
    ) -> Response {
        if interval_only {
            return self.execute_crdt_preview_interval_only(task, collection, document_id);
        }
        let key = (task.request.database_id, task.request.tenant_id);
        let preview = if let Some(engine) = self.crdt_engines.get(&key) {
            engine
                .preview_delta(collection, document_id, delta)
                .map(|preview| {
                    (
                        preview,
                        engine.frontier_digest(task.request.database_id, collection),
                    )
                })
        } else {
            let engine = match crate::engine::crdt::tenant_state::TenantCrdtEngine::new(
                task.request.tenant_id,
                self.core_id as u64,
                nodedb_crdt::ConstraintSet::new(),
            ) {
                Ok(engine) => engine,
                Err(error) => {
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: error.to_string(),
                        },
                    );
                }
            };
            engine
                .preview_delta(collection, document_id, delta)
                .map(|preview| {
                    (
                        preview,
                        engine.frontier_digest(task.request.database_id, collection),
                    )
                })
        };
        let (preview, frontier_digest) = match preview {
            Ok(preview) => preview,
            // Causally-pending operations are the one preview failure that is
            // not permanent: the identical bytes preview cleanly once the
            // missing history arrives. Classifying it as a prevalidation
            // rejection told every caller the delta would never apply, which on
            // the sync path became a terminal reject and lost the write.
            Err(crate::Error::Crdt(nodedb_crdt::CrdtError::PreviewPendingDependencies)) => {
                return self.response_error(
                    task,
                    ErrorCode::RetryableRefusal {
                        reason: format!(
                            "delta for {collection}/{document_id} depends on operations absent \
                             from this collection's document; nothing was applied"
                        ),
                    },
                );
            }
            Err(error) => {
                return self.response_error(
                    task,
                    ErrorCode::RejectedPrevalidation {
                        reason: error.to_string(),
                    },
                );
            }
        };
        let counts = u64::try_from(preview.imported_ops)
            .ok()
            .zip(u64::try_from(preview.trimmed_ops).ok());
        let Some((imported_ops, trimmed_ops)) = counts else {
            return self.response_error(
                task,
                ErrorCode::Internal {
                    detail: "CRDT preview operation count exceeds wire range".into(),
                },
            );
        };
        let result = CrdtPreviewResult {
            post_image_msgpack: preview.post_image_msgpack,
            pre_image_msgpack: preview.pre_image_msgpack,
            imported_ops,
            frontier_digest,
            trimmed_ops,
        };
        match zerompk::to_msgpack_vec(&result) {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(error) => self.response_error(
                task,
                ErrorCode::Internal {
                    detail: format!("CRDT preview response encode: {error}"),
                },
            ),
        }
    }
}

#[cfg(test)]
#[path = "crdt_preview_tests.rs"]
mod tests;
