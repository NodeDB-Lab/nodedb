// SPDX-License-Identifier: BUSL-1.1

//! The rows an aggregate folds: the input sub-plan's rows, or a per-shard
//! scan of the named collection.

use crate::bridge::envelope::{ErrorCode, Response, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::deadline::DeadlineCheck;
use crate::data::executor::handlers::scan_budget_rows::BudgetedScan;
use crate::data::executor::task::ExecutionTask;

/// Aggregate input rows as `(doc_id, msgpack map)`.
pub(in crate::data::executor) type AggregateDocs = Vec<(String, Vec<u8>)>;

impl CoreLoop {
    /// Execute `sub_plan` and decode its rows.
    ///
    /// A child error response is returned unchanged, so its error code
    /// reaches the client. An empty payload is zero rows. A non-empty payload
    /// that is not a MessagePack row array is an internal error, never zero
    /// rows.
    pub(in crate::data::executor) fn input_docs(
        &mut self,
        task: &ExecutionTask,
        sub_plan: &nodedb_physical::physical_plan::PhysicalPlan,
    ) -> Result<AggregateDocs, Box<Response>> {
        let sub_response = self.run_inline_plan(task, sub_plan);
        if sub_response.status == Status::Error {
            return Err(Box::new(sub_response));
        }
        if sub_response.payload.is_empty() {
            return Ok(Vec::new());
        }
        let merged_join = matches!(
            sub_plan,
            nodedb_physical::physical_plan::PhysicalPlan::Query(
                nodedb_physical::physical_plan::QueryOp::ProviderScan { sources, .. }
            ) if sources.iter().any(|s| matches!(s, nodedb_physical::physical_plan::GatheredSource::MergedJoin(_)))
        );
        match crate::data::executor::response_codec::decode_response_to_docs(&sub_response) {
            Some(docs) if merged_join => docs
                .into_iter()
                .map(|(id, row)| {
                    match crate::data::executor::handlers::join::with_bare_names(&row) {
                        Ok(expanded) => Ok((id, expanded)),
                        Err(e) => Err(Box::new(self.response_error(task, e))),
                    }
                })
                .collect(),
            Some(docs) => Ok(docs),
            None => Err(Box::new(
                self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: "aggregate input rows failed to decode: payload is not a \
                             MessagePack row array"
                            .to_string(),
                    },
                ),
            )),
        }
    }

    /// Scan every row of `collection` on this core for an aggregate that passes
    /// `rls_filters` (fail-closed), under the scan byte budget.
    ///
    /// Reads the current version of every row, as `(doc_id, msgpack)`, in
    /// [`CoreLoop::scan_collection`] order. Each kept row is charged to the
    /// budget. A collection past it is `ResourcesExhausted`, never a prefix.
    pub(in crate::data::executor) fn scan_for_aggregate(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        collection: &str,
        rls_filters: &[u8],
    ) -> Result<AggregateDocs, Box<Response>> {
        let did = task.request.database_id.as_u64();
        if let Err(e) = self.prepare_collection_scan(did, tid, collection) {
            return Err(Box::new(self.response_error(task, ErrorCode::from(e))));
        }
        let deadline = DeadlineCheck::for_task(task);
        let scanned = self.scan_collection_within_budget(BudgetedScan {
            database_id: did,
            tenant_id: tid,
            collection,
            rls_filters,
            filters: &[],
            budget_bytes: self.query_tuning.max_scan_result_bytes,
            deadline: &deadline,
        });
        scanned.map_err(|e| Box::new(self.response_error(task, ErrorCode::from(e))))
    }
}
