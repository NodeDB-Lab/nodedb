// SPDX-License-Identifier: BUSL-1.1

//! Statement-time staging for `DocumentOp::BatchInsert` pages dispatched
//! through `MetaOp::StageWrite`.
//!
//! Each row runs the same BASE ∪ OVERLAY validation and encoding as a
//! `PointInsert`, preserving source order and optional `RETURNING` post-images
//! in a single SPSC round trip per page.

use std::collections::HashSet;

use nodedb_physical::physical_plan::{ReturningSpec, ValidTimeBounds, ValidTimeRowMissing};
use nodedb_types::{RlsWriteCheck, RowIdentity, Surrogate};

use super::constraint::StagedStatement;
use super::context::StageCtx;
use super::stage_point_document::{StageInsertRowOptions, StagedInsertRow};
use super::stage_returning::{StageReturning, StagedRowsOf};
use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::returning_rows::StoredRow;
use crate::data::executor::handlers::unbound_surrogate::refuse_unbound;
use crate::data::executor::task::ExecutionTask;
use crate::types::TxnId;

/// Inputs for [`CoreLoop::stage_batch_insert`].
pub(super) struct StageBatchDocumentParams<'a> {
    pub task: &'a ExecutionTask,
    pub tid: u64,
    pub txn_id: TxnId,
    pub collection: &'a str,
    pub documents: &'a [(String, Vec<u8>)],
    pub surrogates: &'a [Surrogate],
    pub if_absent: bool,
    pub returning: Option<&'a ReturningSpec>,
    pub rls_filters: &'a [u8],
    pub rls_write_check: &'a RlsWriteCheck,
    pub valid_times: &'a [ValidTimeBounds],
}

impl CoreLoop {
    /// Stage every row of a `DocumentOp::BatchInsert` page into
    /// `txn_overlays[txn_id]`.
    pub(super) fn stage_batch_insert(&mut self, params: StageBatchDocumentParams<'_>) -> Response {
        let StageBatchDocumentParams {
            task,
            tid,
            txn_id,
            collection,
            documents,
            surrogates,
            if_absent,
            returning,
            rls_filters,
            rls_write_check,
            valid_times,
        } = params;

        if surrogates.len() != documents.len() {
            return self.response_error(
                task,
                ErrorCode::Internal {
                    detail: format!(
                        "document batch insert for '{collection}' carries {} documents but {} \
                         surrogates",
                        documents.len(),
                        surrogates.len(),
                    ),
                },
            );
        }
        if valid_times.len() != documents.len() {
            return self.response_error(
                task,
                crate::Error::from(ValidTimeRowMissing {
                    index: valid_times.len().min(documents.len()),
                    carried: valid_times.len(),
                }),
            );
        }
        for surrogate in surrogates {
            if let Some(refusal) = refuse_unbound("document", collection, *surrogate) {
                return self.response_error(task, refusal);
            }
        }

        let returning_spec = returning.map(|spec| StageReturning { spec, rls_filters });
        let retain_body = returning_spec.is_some();
        let database_id = task.request.database_id.as_u64();
        let track_unique = self.unique_config(database_id, tid, collection).is_some();
        let mut written_surrogates: HashSet<u32> = if track_unique {
            HashSet::with_capacity(documents.len())
        } else {
            HashSet::new()
        };
        let mut affected = 0usize;
        let mut stored_rows: Vec<(RowIdentity, Vec<u8>)> = if retain_body {
            Vec::with_capacity(documents.len())
        } else {
            Vec::new()
        };

        for (((document_id, value), surrogate), valid_time) in
            documents.iter().zip(surrogates).zip(valid_times)
        {
            let row_id = RowIdentity::from_user_key(document_id.as_str());
            let ctx = StageCtx::new(task, tid, txn_id, collection, row_id.clone(), *surrogate);
            let opts = StageInsertRowOptions {
                if_absent,
                rls_write_check,
                valid_time: *valid_time,
                retain_body,
                // Check UNIQUE once for the entire page after the loop so a
                // 4,096-row page is O(N) instead of O(N^2).
                check_unique: false,
            };
            match self.stage_point_insert_row(&ctx, value, &opts) {
                Ok(StagedInsertRow::Skipped) => {}
                Ok(StagedInsertRow::Staged(maybe_body)) => {
                    affected += 1;
                    if track_unique {
                        written_surrogates.insert(surrogate.as_u32());
                    }
                    if let Some(body) = maybe_body {
                        stored_rows.push((row_id, body));
                    }
                }
                Err(e) => return self.response_error(task, e),
            }
        }

        if !written_surrogates.is_empty() {
            let coll_key = (
                task.request.database_id,
                task.request.tenant_id,
                collection.to_string(),
            );
            if let Err(e) = self.stage_overlay_unique_post_state(
                &StagedStatement {
                    database_id,
                    tid,
                    txn_id,
                    coll_key: &coll_key,
                },
                &written_surrogates,
            ) {
                return self.response_error(task, e);
            }
        }

        if let Some(spec) = returning_spec {
            let rows: Vec<StoredRow<'_>> = stored_rows
                .iter()
                .map(|(id, body)| (id, body.as_slice()))
                .collect();
            self.staged_returning_response(
                StagedRowsOf {
                    task,
                    database_id: task.request.database_id.as_u64(),
                    tid,
                    collection,
                },
                spec,
                affected as u64,
                &rows,
            )
        } else {
            self.stage_count_response(task, affected)
        }
    }
}

#[cfg(test)]
#[path = "stage_batch_document_tests.rs"]
mod tests;
