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
use nodedb_types::Value;
use tracing::debug;

use crate::bridge::envelope::Response;
use crate::bridge::scan_filter::decode_scan_filters;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::columnar_resolve::{
    ResolveVersionedDeleteParams, ResolveVersionedUpdateParams,
};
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
        // A core with no engine for the collection holds none of its rows, so
        // it resolves no row. A pass received from another node runs on every
        // core of this node, and only the vShard's core holds the rows.
        let Some(engine) = self.columnar_engines.get(&key) else {
            if let Err(e) = decode_scan_filters(filters, "columnar DML filter") {
                return self.response_error(task, e);
            }
            // Encode a flat per-row array so multi-core `merge_msgpack_arrays`
            // concatenates per-core payloads cleanly.
            let encoded = if is_update {
                response_codec::encode(&Vec::<(Value, Vec<Value>, i64)>::new())
            } else {
                response_codec::encode(&Vec::<(Value, i64)>::new())
            };
            return match encoded {
                Ok(bytes) => self.response_with_payload(task, bytes),
                Err(e) => self.response_error(task, e),
            };
        };

        let schema = engine.schema().clone();

        // A filter that does not decode refuses the statement. Read as no
        // filter, it would resolve every row.
        let filter_predicates = match decode_scan_filters(filters, "columnar DML filter") {
            Ok(filters) => filters,
            Err(e) => return self.response_error(task, e),
        };

        let tid = task.request.tenant_id.as_u64();
        // Encode a flat per-row array so multi-core `merge_msgpack_arrays`
        // concatenates per-core payloads cleanly.
        let payload =
            if is_update {
                let (rows, expected_versions) = match self
                    .resolve_columnar_update_rows_with_versions(ResolveVersionedUpdateParams {
                        database_id: task.request.database_id,
                        tid,
                        collection,
                        schema: &schema,
                        filter_predicates: &filter_predicates,
                        updates,
                        rls_write_check,
                    }) {
                    Ok(resolved) => resolved,
                    Err(e) => return self.response_error(task, e),
                };
                let entries: Vec<(Value, Vec<Value>, i64)> = rows
                    .into_iter()
                    .zip(expected_versions)
                    .map(|((pk, values), expected_version)| (pk, values, expected_version))
                    .collect();
                response_codec::encode(&entries)
            } else {
                let (pks, expected_versions) = match self
                    .resolve_columnar_delete_rows_with_versions(ResolveVersionedDeleteParams {
                        database_id: task.request.database_id,
                        tid,
                        collection,
                        schema: &schema,
                        filter_predicates: &filter_predicates,
                        rls_write_check,
                    }) {
                    Ok(resolved) => resolved,
                    Err(e) => return self.response_error(task, e),
                };
                let entries: Vec<(Value, i64)> = pks.into_iter().zip(expected_versions).collect();
                response_codec::encode(&entries)
            };

        match payload {
            Ok(bytes) => self.response_with_payload(task, bytes),
            Err(e) => self.response_error(task, e),
        }
    }
}
