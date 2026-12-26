// SPDX-License-Identifier: BUSL-1.1

//! The rows a columnar predicate `UPDATE` inside a transaction block writes.
//!
//! Two callers share one selection. `stage_columnar_update` stages the rows.
//! `execute_columnar_block_resolve` reports them, for an update that assigns
//! a primary-key column: the Control Plane binds the surrogate of each new
//! key and stages the result as a `ResolvedUpdate`.

use nodedb_columnar::pk_index::encode_pk;
use nodedb_types::columnar::ColumnarSchema;
use nodedb_types::value::Value;

use super::stage_columnar_admission::check_installable_rows;
use super::stage_columnar_dml::StageColumnarUpdateParams;
use super::stage_columnar_schema::StageDisplacedPkCheck;
use crate::bridge::envelope::{ErrorCode, Response};
use crate::bridge::scan_filter::decode_scan_filters;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::bitemporal_time::raised_above;
use crate::data::executor::enforcement::check_constraint::CheckSubqueries;
use crate::data::executor::handlers::columnar_assignments::ColumnarAssignments;
use crate::data::executor::handlers::columnar_resolve_dml::{
    ResolvedUpdateEntry, resolved_update_entry,
};
use crate::data::executor::handlers::columnar_row_key::ColumnarKeyColumns;
use crate::data::executor::handlers::columnar_write::system_stamp::stored_stamp;
use crate::data::executor::response_codec;
use crate::types::TenantId;

/// The matched rows of a block's update and their post-images, each with the
/// surrogate or slot the row was read under. The two lists are aligned.
pub(super) struct ResolvedBlockUpdate {
    pub(super) schema: ColumnarSchema,
    pub(super) base_rows: Vec<(u32, Vec<Value>)>,
    pub(super) new_rows: Vec<(u32, Vec<Value>)>,
}

/// Whether any post-image of `new_rows` names another primary key than its
/// row of `base_rows`.
pub(super) fn moves_a_row(
    schema: &ColumnarSchema,
    collection: &str,
    base_rows: &[(u32, Vec<Value>)],
    new_rows: &[(u32, Vec<Value>)],
) -> crate::Result<bool> {
    let key_columns = ColumnarKeyColumns::require(schema, "UPDATE")?;
    for ((_, old_row), (_, new_row)) in base_rows.iter().zip(new_rows) {
        let old_key = encode_pk(&key_columns.key_of(old_row, collection)?);
        if old_key != encode_pk(&key_columns.key_of(new_row, collection)?) {
            return Ok(true);
        }
    }
    Ok(false)
}

impl CoreLoop {
    /// Report the rows a block's columnar `UPDATE` writes, as
    /// [`ResolvedUpdateEntry`] rows without versions. Stages nothing.
    ///
    /// The pass carries no subquery values. The `ResolvedUpdate` it leads to
    /// stages with them, and that stage judges the same post-images.
    pub(in crate::data::executor) fn execute_columnar_block_resolve(
        &mut self,
        params: StageColumnarUpdateParams<'_>,
    ) -> Response {
        let task = params.task;
        let collection = params.collection;
        let held = std::mem::replace(
            &mut self.apply_scope.check_subqueries,
            CheckSubqueries::Judged,
        );
        let resolved = self.resolve_block_columnar_update(params);
        self.apply_scope.check_subqueries = held;
        let resolved = match resolved {
            Ok(resolved) => resolved,
            Err(resp) => return resp,
        };
        let entries = match resolved {
            Some(resolved) => block_entries(collection, resolved),
            None => Ok(Vec::new()),
        };
        match entries.and_then(|entries| response_codec::encode(&entries)) {
            Ok(bytes) => self.response_with_payload(task, bytes),
            Err(e) => self.response_error(task, e),
        }
    }

    /// Match the rows of a block's `UPDATE` in the current BASE ∪ OVERLAY
    /// view, build each post-image, and decide the write policy, the row
    /// limits and the constraints for all of them. `None` when the
    /// collection holds no row.
    pub(super) fn resolve_block_columnar_update(
        &mut self,
        params: StageColumnarUpdateParams<'_>,
    ) -> Result<Option<ResolvedBlockUpdate>, Response> {
        let StageColumnarUpdateParams {
            task,
            tid,
            txn_id,
            collection,
            filter_bytes,
            updates,
            rls_write_check,
            system_as_of,
            returning: _,
        } = params;

        let coll_key = (
            task.request.database_id,
            TenantId::new(tid),
            collection.to_string(),
        );

        if self.is_empty_registered_columnar(&coll_key) {
            if let Err(e) = decode_scan_filters(filter_bytes, "columnar UPDATE filter") {
                return Err(self.response_error(task, e));
            }
            return Ok(None);
        }

        // Column-name -> index resolution needs the schema; the resolver
        // already validates the engine + PK requirement and clones the schema,
        // but fetch it once here for the update application below.
        let schema = self.columnar_engine_schema(task, tid, txn_id, collection)?;

        let affected_rows = self.columnar_txn_matching_rows(
            task,
            tid,
            txn_id,
            collection,
            filter_bytes,
            system_as_of,
        )?;

        // Resolve every post-image and let the policy decide all of them before
        // the first staged put: the post-image is what the policy governs, and
        // it only exists once the assignments are applied. A refusal partway
        // through would leave the rows ahead of it staged and visible to this
        // transaction's own reads.
        //
        // An expression assignment evaluates against each row's pre-image, and
        // each post-image meets the declared column rule, as on the durable
        // path.
        let assignments = match ColumnarAssignments::bind(&schema, updates) {
            Ok(a) => a,
            Err(e) => return Err(self.response_error(task, e)),
        };
        let affected = affected_rows.len();
        let crs = self.crs_context();
        let mut new_rows: Vec<(u32, Vec<Value>)> = Vec::with_capacity(affected);
        let mut base_rows: Vec<(u32, Vec<Value>)> = Vec::with_capacity(affected);
        for (surrogate, row) in affected_rows {
            match assignments.apply(&schema, row.clone(), &crs) {
                Ok(r) => new_rows.push((surrogate, r)),
                Err(e) => return Err(self.response_error(task, e)),
            }
            base_rows.push((surrogate, row));
        }
        // A bitemporal row's new version takes the statement's system time,
        // raised above the version it supersedes, never the pre-image's.
        if let Some(ts_idx) = schema.ts_system_idx() {
            let base = self.columnar_system_ordinal(None, 0);
            for ((_, new_row), (_, row)) in new_rows.iter_mut().zip(&base_rows) {
                let stamp = raised_above(base, stored_stamp(&schema, row));
                self.observe_bitemporal_ordinal(stamp);
                if let Some(cell) = new_row.get_mut(ts_idx) {
                    *cell = Value::Integer(stamp);
                }
            }
        }
        let rows = new_rows.iter().map(|(_, row)| row.as_slice());
        if let Err(e) = check_installable_rows(collection, &schema, rows) {
            return Err(self.response_error(task, e));
        }
        let geom_rows = new_rows.iter().map(|(_, row)| row.as_slice());
        if let Err(e) = self.check_columnar_geometry_rows(task, &schema, collection, geom_rows) {
            return Err(self.response_error(task, ErrorCode::from(e)));
        }
        self.stage_admit_columnar_rows(
            task,
            rls_write_check,
            base_rows.iter().map(|(_, row)| row.as_slice()),
            &schema,
            tid,
            collection,
        )?;
        self.stage_admit_columnar_rows(
            task,
            rls_write_check,
            new_rows.iter().map(|(_, row)| row.as_slice()),
            &schema,
            tid,
            collection,
        )?;
        self.stage_admit_displaced_columnar_pks(StageDisplacedPkCheck {
            task,
            rls_write_check,
            txn_id,
            coll_key: &coll_key,
            schema: &schema,
            base_rows: &base_rows,
            new_rows: &new_rows,
            tid,
            collection,
        })?;
        for (_, row) in &new_rows {
            if let Err(e) = self.check_columnar_constraints(
                task.request.database_id.as_u64(),
                tid,
                collection,
                &schema,
                row,
            ) {
                return Err(self.response_error(task, e));
            }
        }

        Ok(Some(ResolvedBlockUpdate {
            schema,
            base_rows,
            new_rows,
        }))
    }
}

/// The reported entries of a resolved block update.
fn block_entries(
    collection: &str,
    resolved: ResolvedBlockUpdate,
) -> crate::Result<Vec<ResolvedUpdateEntry>> {
    let ResolvedBlockUpdate {
        schema,
        base_rows,
        new_rows,
    } = resolved;
    let key_columns = ColumnarKeyColumns::require(&schema, "UPDATE")?;
    base_rows
        .iter()
        .zip(new_rows)
        .map(|((_, old_row), (_, new_row))| {
            let pk = key_columns.key_of(old_row, collection)?;
            resolved_update_entry(&key_columns, collection, pk, new_row, None)
        })
        .collect()
}
