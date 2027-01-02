// SPDX-License-Identifier: BUSL-1.1

//! Bare `DocumentOp::IndexLookup` handler and bounded surrogate capture for
//! transaction read-set validation (`#801`).

use nodedb_types::StorageKey;

use crate::bridge::envelope::{ErrorCode, MAX_TRACKED_INDEX_POINTS, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;

/// Capture candidate surrogates for a document secondary-index read when
/// running inside an active transaction, returning `None` if the candidate set
/// exceeds [`MAX_TRACKED_INDEX_POINTS`] so commit validation degrades cleanly
/// to `ReadKey::Predicate`.
pub(super) fn capture_read_surrogates(in_txn: bool, doc_ids: &[StorageKey]) -> Option<Vec<u32>> {
    if !in_txn || doc_ids.len() > MAX_TRACKED_INDEX_POINTS {
        return None;
    }
    Some(doc_ids.iter().map(|k| k.surrogate().as_u32()).collect())
}

impl CoreLoop {
    /// Execute a secondary index lookup: find all doc IDs where `path = value`.
    ///
    /// Returns a JSON array of document IDs as the payload.
    pub(in crate::data::executor) fn execute_document_index_lookup(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        collection: &str,
        path: &str,
        value: &str,
        system_time: &nodedb_types::SystemTimeScope,
    ) -> Response {
        match self.index_lookup_keys(task, tid, collection, path, value, system_time) {
            Ok(doc_ids) => {
                let read_surrogates =
                    capture_read_surrogates(task.request.txn_id.is_some(), &doc_ids);
                let doc_ids: Vec<String> = doc_ids.iter().map(|k| k.to_string()).collect();
                let payload = serde_json::json!(doc_ids);
                match sonic_rs::to_vec(&payload) {
                    Ok(bytes) => {
                        let mut resp = self.response_with_payload(task, bytes);
                        resp.read_surrogates = read_surrogates;
                        resp
                    }
                    Err(e) => self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: format!("index lookup encode: {e}"),
                        },
                    ),
                }
            }
            Err(e) => self.response_error(task, e),
        }
    }
}
