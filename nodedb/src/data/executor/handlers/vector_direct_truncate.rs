// SPDX-License-Identifier: BUSL-1.1

//! `VectorOp::DirectTruncate`: remove every row of a vector-primary
//! collection.
//!
//! The index is detached whole, and an empty index with the same
//! configuration and registered payload indexes takes its place. Then every
//! sidecar row ends, whether or not a node is bound to it. The detached index
//! goes once every row ended. A row that fails puts it back, with the undo a
//! rolled-back transaction uses.

use nodedb_types::Surrogate;
use tracing::debug;

use crate::bridge::envelope::Response;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::newest_ordinals::collection_vshard;
use crate::data::executor::task::ExecutionTask;

impl CoreLoop {
    /// Handle `VectorOp::DirectTruncate`. Reports the number of rows removed.
    pub(in crate::data::executor) fn execute_vector_direct_truncate(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        collection: &str,
        field: &str,
    ) -> Response {
        debug!(core = self.core_id, %collection, %field, "vector direct truncate");
        let database_id = task.request.database_id.as_u64();
        let index_key = CoreLoop::vector_index_key(database_id, tid, collection, field);

        // No index means no row was ever written: nothing to remove.
        if !self.vector_collections.contains_key(&index_key) {
            return self.truncate_response(task, 0);
        }

        let surrogates: Vec<Surrogate> =
            match self.scan_vector_sidecar_matches(database_id, tid, collection, &[]) {
                Ok(s) => s,
                Err(e) => return self.response_error(task, e),
            };

        // A name with no vShard here is refused before the first row changes.
        if let Err(e) = collection_vshard(task.request.database_id, collection) {
            return self.response_error(task, e);
        }
        // The index is detached whole and an empty one takes its place. A row
        // that fails puts the index and every removed row back, so the
        // statement leaves no effect.
        let mut undo =
            match self.detach_vector_rows_for_truncate(&index_key, tid, collection, &surrogates) {
                Ok(undo) => vec![undo],
                Err(e) => return self.undo_vector_direct_write(task, tid, Vec::new(), e.into()),
            };
        for (at, surrogate) in surrogates.iter().enumerate() {
            let gone = self.check_later_removal(at).and_then(|()| {
                self.delete_vector_sidecar(database_id, tid, collection, *surrogate)
            });
            if let Err(e) = gone {
                return self.undo_vector_direct_write(task, tid, undo, e);
            }
        }

        // Every row is gone. Dropping the detached index removes its nodes,
        // its sealed segments with their files, and its payload bitmaps.
        self.finalize_vector_truncates(&mut undo);
        if let Err(e) =
            self.settle_vector_direct_write(task, &index_key, tid, collection, &surrogates)
        {
            return self.response_error(task, e);
        }
        self.invalidate_aggregate_cache_for_collection(database_id, tid, collection);

        let truncated = surrogates.len();
        debug!(core = self.core_id, %collection, truncated, "vector direct truncate complete");
        self.truncate_response(task, truncated)
    }
}
