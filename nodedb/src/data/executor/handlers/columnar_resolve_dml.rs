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
//! `ResolvedDelete` it then proposes. An `UPDATE` that assigns a primary-key
//! column resolves here too, and each row that moves reports its new key, so
//! the Control Plane binds the surrogate of that key. Inside a transaction
//! block the pass reads the rows the block sees
//! (`stage_write::stage_columnar_resolve`).
//!
//! Read-only: this handler never calls `engine.update` / `engine.delete`, so
//! it takes the engine by shared reference. A rejected row refuses the whole
//! statement, exactly as `execute_columnar_update` / `execute_columnar_delete`
//! do — the caller never sees a partial resolved set.

use nodedb_columnar::pk_index::encode_pk;
use nodedb_physical::physical_plan::UpdateValue;
use nodedb_types::Value;
use tracing::debug;

use crate::bridge::envelope::Response;
use crate::bridge::scan_filter::decode_scan_filters;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::columnar_resolve::{
    ResolveVersionedDeleteParams, ResolveVersionedUpdateParams,
};
use crate::data::executor::handlers::columnar_row_key::ColumnarKeyColumns;
use crate::data::executor::response_codec;
use crate::data::executor::task::ExecutionTask;

/// One row of an update resolve, as the Control Plane reads it: the primary
/// key the row has, its full post-image, its live version, and its new
/// primary key when the post-image moves it. A resolve inside a transaction
/// block reports no version.
pub(in crate::data::executor) type ResolvedUpdateEntry =
    (Value, Vec<Value>, Option<i64>, Option<Value>);

/// The [`ResolvedUpdateEntry`] of the row at `pk` whose post-image is
/// `new_row`.
pub(in crate::data::executor) fn resolved_update_entry(
    key_columns: &ColumnarKeyColumns,
    collection: &str,
    pk: Value,
    new_row: Vec<Value>,
    version: Option<i64>,
) -> crate::Result<ResolvedUpdateEntry> {
    let new_key = key_columns.key_of(&new_row, collection)?;
    let moved = encode_pk(&new_key) != encode_pk(&pk);
    Ok((pk, new_row, version, moved.then_some(new_key)))
}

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
                response_codec::encode(&Vec::<ResolvedUpdateEntry>::new())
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
                let entries = ColumnarKeyColumns::require(&schema, "UPDATE").and_then(|cols| {
                    rows.into_iter()
                        .zip(expected_versions)
                        .map(|((pk, values), version)| {
                            resolved_update_entry(&cols, collection, pk, values, Some(version))
                        })
                        .collect::<crate::Result<Vec<ResolvedUpdateEntry>>>()
                });
                match entries {
                    Ok(entries) => response_codec::encode(&entries),
                    Err(e) => return self.response_error(task, e),
                }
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
