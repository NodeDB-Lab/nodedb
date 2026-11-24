// SPDX-License-Identifier: BUSL-1.1

//! Read-only preview of an interval-only CRDT sync delta.
//!
//! The delta carries no Loro operation, so the preview imports nothing. Both
//! images are the row as the authoritative state holds it. A write policy
//! judges that row, and the frontier digest fences the apply against it.

use nodedb_types::CrdtPreviewResult;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;

use super::crdt_apply::CRDT_INTERVAL_ONLY_ROW_MISSING;

impl CoreLoop {
    /// Preview an interval-only write on `document_id` without creating
    /// tenant or collection state. A missing row is a terminal refusal.
    pub(super) fn execute_crdt_preview_interval_only(
        &mut self,
        task: &ExecutionTask,
        collection: &str,
        document_id: &str,
    ) -> Response {
        let database_id = task.request.database_id;
        let key = (database_id, task.request.tenant_id);
        let preview = match self.crdt_engines.get(&key) {
            Some(engine) => engine
                .preview_current_row(collection, document_id)
                .map(|preview| Some((preview, engine.frontier_digest(database_id, collection)))),
            None => Ok(None),
        };
        let (preview, frontier_digest) = match preview {
            Ok(Some((preview, digest))) if preview.post_image.is_some() => (preview, digest),
            Ok(_) => {
                return self.response_error(
                    task,
                    ErrorCode::RejectedConstraint {
                        constraint: CRDT_INTERVAL_ONLY_ROW_MISSING.to_string(),
                        detail: format!(
                            "an interval-only delta for {collection}/{document_id} names a row \
                             that does not exist; nothing was applied"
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
        let result = CrdtPreviewResult {
            post_image_msgpack: preview.post_image_msgpack,
            pre_image_msgpack: preview.pre_image_msgpack,
            imported_ops: 0,
            frontier_digest,
            trimmed_ops: 0,
        };
        match zerompk::to_msgpack_vec(&result) {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(error) => self.response_error(
                task,
                ErrorCode::Internal {
                    detail: format!("CRDT interval-only preview encode: {error}"),
                },
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use loro::LoroValue;

    use crate::bridge::envelope::{ErrorCode, Status};
    use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};

    #[test]
    fn an_existing_row_previews_as_it_is() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _request_tx, _response_rx) = make_core_with_dir(dir.path());
        let task = make_default_task();
        let source = nodedb_crdt::CrdtState::new(42).expect("source");
        source
            .upsert("docs", "one", &[("value", LoroValue::String("v1".into()))])
            .expect("write");
        let snapshot = source.export_snapshot().expect("snapshot");
        core.get_crdt_engine(task.request.database_id, task.request.tenant_id)
            .expect("engine")
            .import_snapshot_bytes("docs", &snapshot, &nodedb_crs::CrsContext::builtin_only())
            .expect("import");
        let response = core.execute_crdt_preview_apply(&task, "docs", "one", &[], true);
        assert_eq!(response.status, Status::Ok);
        let result: nodedb_types::CrdtPreviewResult =
            zerompk::from_msgpack(response.payload.as_bytes()).expect("preview result");
        assert_eq!(result.imported_ops, 0);
        assert_eq!(result.post_image_msgpack, result.pre_image_msgpack);
    }

    #[test]
    fn a_missing_row_is_a_typed_refusal() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _request_tx, _response_rx) = make_core_with_dir(dir.path());
        let task = make_default_task();
        let response = core.execute_crdt_preview_apply(&task, "docs", "missing", &[], true);
        assert_eq!(response.status, Status::Error);
        assert!(
            matches!(
                response.error_code.as_deref(),
                Some(ErrorCode::RejectedConstraint { constraint, .. })
                    if constraint == super::CRDT_INTERVAL_ONLY_ROW_MISSING
            ),
            "got {:?}",
            response.error_code
        );
    }
}
