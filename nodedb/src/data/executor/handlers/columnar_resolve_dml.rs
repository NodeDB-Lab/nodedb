// SPDX-License-Identifier: BUSL-1.1

//! Data Plane handler for `ColumnarOp::ResolveDml`.
//!
//! Runs the SAME row-selection and assignment logic
//! `execute_columnar_update` / `execute_columnar_delete` use
//! (`columnar_resolve.rs`), but only reports the result instead of applying
//! it: the Control Plane runs this before proposing a governed predicate
//! `UPDATE`/`DELETE` through Raft, because a follower has no writing identity
//! to evaluate the predicate against, and it needs the exact row images the
//! predicate resolved to — not a JSON-lossy re-encoding of them — to decide
//! the write policy and build the `ColumnarOp::ResolvedUpdate` /
//! `ResolvedDelete` it then proposes.
//!
//! Read-only: this handler never calls `engine.update` / `engine.delete`, so
//! it takes the engine by shared reference. A rejected row refuses the whole
//! statement, exactly as `execute_columnar_update` / `execute_columnar_delete`
//! do — the caller never sees a partial resolved set.

use nodedb_physical::physical_plan::UpdateValue;
use tracing::debug;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::bridge::scan_filter::decode_scan_filters;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::columnar_resolve::{
    ResolveDeleteRowsParams, ResolveUpdateRowsParams,
};
use crate::data::executor::handlers::columnar_row_key::ColumnarKeyColumns;
use crate::data::executor::response_codec;
use crate::data::executor::task::ExecutionTask;

impl CoreLoop {
    /// Handle `ColumnarOp::ResolveDml`: resolve the rows `filters` (and, for
    /// an update, `updates`) would touch, decide the write policy against
    /// each one, and report the resolved set. Mutates nothing.
    pub(in crate::data::executor) fn execute_columnar_resolve_dml(
        &mut self,
        task: &ExecutionTask,
        collection: &str,
        filters: &[u8],
        updates: &[(String, UpdateValue)],
        is_update: bool,
        rls_write_check: &nodedb_types::RlsWriteCheck,
    ) -> Response {
        debug!(core = self.core_id, %collection, is_update, "columnar resolve dml");

        let key = (
            task.request.database_id,
            task.request.tenant_id,
            collection.to_string(),
        );
        let engine = match self.columnar_engines.get(&key) {
            Some(e) => e,
            None => {
                if self.doc_configs.contains_key(&key) {
                    if let Err(e) = decode_scan_filters(filters, "columnar DML filter") {
                        return self.response_error(task, e);
                    }
                    let empty = Vec::<nodedb_types::Value>::new();
                    return match response_codec::encode(&empty) {
                        Ok(bytes) => self.response_with_payload(task, bytes),
                        Err(e) => self.response_error(task, e),
                    };
                }
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!("columnar engine not found for collection '{collection}'"),
                    },
                );
            }
        };

        let schema = engine.schema().clone();
        let op_name = if is_update { "UPDATE" } else { "DELETE" };
        let key_columns = match ColumnarKeyColumns::require(&schema, op_name) {
            Ok(cols) => cols,
            Err(e) => return self.response_error(task, e),
        };

        // A filter that does not decode refuses the statement. Read as no
        // filter, it would resolve every row.
        let filter_predicates = match decode_scan_filters(filters, "columnar DML filter") {
            Ok(filters) => filters,
            Err(e) => return self.response_error(task, e),
        };

        let tid = task.request.tenant_id.as_u64();
        let payload = if is_update {
            let rows = match self.resolve_columnar_update_rows(ResolveUpdateRowsParams {
                key: &key,
                schema: &schema,
                key_columns: &key_columns,
                filter_predicates: &filter_predicates,
                updates,
                rls_write_check,
                tid,
                collection,
            }) {
                Ok(rows) => rows,
                Err(e) => return self.response_error(task, e),
            };
            response_codec::encode(&rows)
        } else {
            let pks = match self.resolve_columnar_delete_rows(ResolveDeleteRowsParams {
                key: &key,
                schema: &schema,
                key_columns: &key_columns,
                filter_predicates: &filter_predicates,
                rls_write_check,
                tid,
                collection,
            }) {
                Ok(pks) => pks,
                Err(e) => return self.response_error(task, e),
            };
            response_codec::encode(&pks)
        };

        match payload {
            Ok(bytes) => self.response_with_payload(task, bytes),
            Err(e) => self.response_error(task, e),
        }
    }
}
