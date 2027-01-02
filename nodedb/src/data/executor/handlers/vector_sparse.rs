// SPDX-License-Identifier: BUSL-1.1

//! Sparse vector index handlers: insert, search, delete.
//!
//! Operates on `SparseInvertedIndex` instances owned by the CoreLoop.

use tracing::{debug, warn};

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;
use crate::engine::vector::sparse::SparseInvertedIndex;

/// Parameters for [`CoreLoop::execute_sparse_search`].
pub(in crate::data::executor) struct SparseSearchParams<'a> {
    pub collection: &'a str,
    pub field_name: &'a str,
    pub query_entries: &'a [(u32, f32)],
    pub top_k: Option<usize>,
    /// Serialized `Vec<ScanFilter>`: the statement's residual `WHERE`.
    /// Empty when none applies.
    pub filters: &'a [u8],
    /// Serialized `Vec<ScanFilter>`: RLS / permission-tree filters.
    /// Evaluated fail-closed before `filters`.
    pub rls_filters: &'a [u8],
    /// The system time the search reads at.
    pub system_time: nodedb_types::SystemTimeScope,
}

impl CoreLoop {
    /// Get or create a sparse inverted index for a collection/field.
    pub(in crate::data::executor) fn get_or_create_sparse_index(
        &mut self,
        database_id: u64,
        tid: u64,
        collection: &str,
        field_name: &str,
    ) -> &mut SparseInvertedIndex {
        let key = Self::sparse_index_key(database_id, tid, collection, field_name);
        self.sparse_vector_indexes.entry(key).or_default()
    }

    /// Build the tuple key for sparse vector indexes.
    pub(in crate::data::executor) fn sparse_index_key(
        database_id: u64,
        tid: u64,
        collection: &str,
        field_name: &str,
    ) -> (
        nodedb_types::DatabaseId,
        crate::types::TenantId,
        String,
        String,
    ) {
        let field = if field_name.is_empty() {
            "_sparse".to_string()
        } else {
            field_name.to_string()
        };
        (
            nodedb_types::DatabaseId::new(database_id),
            crate::types::TenantId::new(tid),
            collection.to_string(),
            field,
        )
    }

    /// Insert a sparse vector for a document.
    pub(in crate::data::executor) fn execute_sparse_insert(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        collection: &str,
        field_name: &str,
        doc_id: &str,
        entries: &[(u32, f32)],
    ) -> Response {
        debug!(
            core = self.core_id,
            %collection,
            %field_name,
            %doc_id,
            nnz = entries.len(),
            "sparse insert"
        );

        let sv = match nodedb_types::SparseVector::from_entries(entries.to_vec()) {
            Ok(sv) => sv,
            Err(e) => {
                return self.response_error(
                    task,
                    ErrorCode::DataException {
                        detail: e.to_string(),
                    },
                );
            }
        };

        let database_id = task.request.database_id.as_u64();
        // The document's live version ends at this write's system time, so a
        // read at an earlier cut still scores it.
        let ordinal = self.bitemporal_ordinal();
        let index = self.get_or_create_sparse_index(database_id, tid, collection, field_name);
        index.insert_at(doc_id, &sv, ordinal);
        self.checkpoint_coordinator.mark_dirty("vector", 1);
        // Sparse vectors are keyed by `doc_id: String` — no cross-engine
        // surrogate — so the write is noted with no row key.
        if let Err(e) = self.note_collection_write(task, collection) {
            return self.response_error(task, e);
        }
        self.response_ok(task)
    }

    /// Search the sparse inverted index via dot-product scoring.
    ///
    /// `filters` is the statement's residual `WHERE` (serialized
    /// `Vec<ScanFilter>`). With one, the candidate window widens, as a dense
    /// vector search's does. Each hit carries its body for the filter and
    /// the projection. The Control Plane applies the filter and the `top_k`
    /// cut.
    pub(in crate::data::executor) fn execute_sparse_search(
        &self,
        task: &ExecutionTask,
        tid: u64,
        params: SparseSearchParams<'_>,
    ) -> Response {
        let SparseSearchParams {
            collection,
            field_name,
            query_entries,
            top_k,
            filters,
            rls_filters,
            system_time,
        } = params;
        // A read at a cut scores the version of each document visible there.
        // A transaction snapshot also merges the block's staged writes.
        let deadline = crate::data::executor::deadline::DeadlineCheck::for_task(task);
        let cut = match super::search_cut::SearchCut::of(system_time) {
            Ok(cut) => cut,
            Err(e) => return self.response_error(task, e),
        };
        let has_filters = !filters.is_empty() || !rls_filters.is_empty();
        let effective_top_k = top_k.unwrap_or(usize::MAX);
        debug!(
            core = self.core_id,
            %collection,
            %field_name,
            query_nnz = query_entries.len(),
            ?top_k,
            filtered = has_filters,
            "sparse search"
        );

        let query = match nodedb_types::SparseVector::from_entries(query_entries.to_vec()) {
            Ok(sv) => sv,
            Err(e) => {
                return self.response_error(
                    task,
                    ErrorCode::DataException {
                        detail: e.to_string(),
                    },
                );
            }
        };

        let rls: Vec<nodedb_query::scan_filter::ScanFilter> = if rls_filters.is_empty() {
            Vec::new()
        } else {
            match zerompk::from_msgpack(rls_filters) {
                Ok(filters) => filters,
                Err(e) => {
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: format!("sparse search rls filter decode: {e}"),
                        },
                    );
                }
            }
        };
        let residual: Vec<nodedb_query::scan_filter::ScanFilter> = if filters.is_empty() {
            Vec::new()
        } else {
            match zerompk::from_msgpack(filters) {
                Ok(filters) => filters,
                Err(e) => {
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: format!("sparse search residual filter decode: {e}"),
                        },
                    );
                }
            }
        };

        let database_id = task.request.database_id.as_u64();
        let key = Self::sparse_index_key(database_id, tid, collection, field_name);
        if deadline.expired_now() {
            return self.response_error(task, deadline.error_code());
        }
        // Each hit's `id` is its surrogate's storage key and `doc_id` stays
        // unset, as in the dense vector search. The Control-Plane translator
        // resolves the surrogate to the user PK. An absent index ranks
        // nothing, and the staged rows still merge below.
        let mut hits = match self.sparse_vector_indexes.get(&key) {
            None => Vec::new(),
            Some(index) => match super::vector_sparse_window::rank_sparse_window(
                effective_top_k,
                &rls,
                &residual,
                &self.crs_context(),
                |k| match cut.at {
                    Some(at) => crate::engine::vector::sparse::search::dot_product_topk_at(
                        index, &query, k, at,
                    ),
                    None => {
                        crate::engine::vector::sparse::search::dot_product_topk(index, &query, k)
                    }
                },
                |hit| self.attach_body(database_id, tid, collection, true, cut.at, hit),
            ) {
                Ok(hits) => hits,
                Err(e) => return self.response_error(task, e),
            },
        };

        // A historical read sees committed rows only, never staged ones. With
        // RLS/residual filters inside a transaction, the Control Plane makes
        // the filter + top-k cut after merging staged hits. Outside one, enforce
        // fail-closed RLS before WHERE here.
        if deadline.expired_now() {
            return self.response_error(task, deadline.error_code());
        }
        let overlay_txn = task.request.txn_id.filter(|_| cut.merge_overlay);
        if let Some(txn_id) = overlay_txn {
            let truncate_to = if rls.is_empty() && residual.is_empty() {
                effective_top_k
            } else {
                usize::MAX
            };
            if let Err(e) = self.merge_sparse_overlay_into_search(
                super::transaction::overlay::SparseMergeParams {
                    txn_id,
                    database_id: task.request.database_id,
                    tid: crate::types::TenantId::new(tid),
                    collection,
                    field_name,
                    query: &query,
                    truncate_to,
                },
                &mut hits,
            ) {
                return self.response_error(task, e);
            }
        } else if (!rls.is_empty() || !residual.is_empty())
            && let Err(e) = super::vector_search_window::keep_passing(
                &mut hits,
                &rls,
                &residual,
                &self.crs_context(),
                top_k,
            )
        {
            return self.response_error(task, e);
        }

        match super::super::response_codec::encode(&hits) {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(e) => {
                warn!(core = self.core_id, error = %e, "sparse search encode failed");
                self.response_error(task, ErrorCode::from(e))
            }
        }
    }

    /// Delete a document from the sparse inverted index.
    pub(in crate::data::executor) fn execute_sparse_delete(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        collection: &str,
        field_name: &str,
        doc_id: &str,
    ) -> Response {
        debug!(core = self.core_id, %collection, %field_name, %doc_id, "sparse delete");

        let database_id = task.request.database_id.as_u64();
        let key = Self::sparse_index_key(database_id, tid, collection, field_name);
        let ordinal = self.bitemporal_ordinal();
        let Some(index) = self.sparse_vector_indexes.get_mut(&key) else {
            return self.response_error(task, ErrorCode::NotFound);
        };

        if index.delete_at(doc_id, ordinal) {
            self.checkpoint_coordinator.mark_dirty("vector", 1);
            // Sparse vectors are keyed by `doc_id: String` — no cross-engine
            // surrogate — so the write is noted with no row key.
            if let Err(e) = self.note_collection_write(task, collection) {
                return self.response_error(task, e);
            }
            self.response_ok(task)
        } else {
            self.response_error(task, ErrorCode::NotFound)
        }
    }
}

#[cfg(test)]
#[path = "vector_sparse_tests.rs"]
mod tests;
