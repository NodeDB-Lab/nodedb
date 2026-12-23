// SPDX-License-Identifier: BUSL-1.1

//! Statement-time staging for columnar predicate DML —
//! `ColumnarOp::Delete` (`DELETE ... WHERE <predicate>`) and
//! `ColumnarOp::Update` (`UPDATE ... SET col = ... WHERE <predicate>`) —
//! issued inside a `BEGIN..COMMIT` block. The predicate matches the rows the
//! block's snapshot sees (the plan's `system_time`), with the block's staged
//! writes folded in.
//!
//! Mirrors the Document predicate-DML staging (`stage_bulk_delete` /
//! `stage_bulk_update`) onto the columnar overlay: the predicate is evaluated
//! at statement time against the in-transaction view (the committed rows at
//! the match's cut folded with this transaction's own already-staged overlay
//! via [`CoreLoop::merge_overlay_into_columnar_scan`]), so a same-transaction
//! scan observes the delete/update (read-your-own-writes) and the statement
//! reports its real affected-row count immediately.
//!
//! Staged representation:
//! - DELETE stages one `Staged::Tombstone` per affected surrogate — the merge
//!   drops tombstoned surrogates from the in-transaction scan.
//! - UPDATE stages one `Staged::Put` per affected surrogate carrying the
//!   updated row encoded exactly like `stage_columnar_insert` does
//!   (`Value::Array` via `nodedb_types::value_to_msgpack`), so the merge
//!   supersedes the base row with the new body via the same `decode_staged_row`
//!   path a staged INSERT surfaces through. A value-patch `Put` keyed by the
//!   same surrogate is the supersede — no separate tombstone+insert pair is
//!   needed because the overlay is surrogate-keyed and last-writer-wins.
//!
//! Because the matching set is resolved through the overlay merge, a row this
//! transaction just staged (a staged INSERT, or a row an earlier staged
//! UPDATE moved into the predicate) is affected too, not only committed base
//! rows.
//!
//! Row-level security: the write policy decides the whole matching set here —
//! a delete against the row it removes, an update against the post-image the
//! assignments produce — before any overlay entry is written. Deferring that to
//! COMMIT would report `{"affected": N}` for a statement the transaction can
//! never keep, and expose the refused image to its own reads meanwhile.
//!
//! COMMIT resolves the staged post-images and tombstones into the
//! transaction's redo record (`resolve::columnar_image`). The first statement
//! that stages a base row records that row's primary key
//! (`stage_columnar_base_key`), so the redo names the base row a key-changing
//! UPDATE or a DELETE removes. The staged set is resolved from the rows at
//! the match's cut, flushed and in the memtable (plus overlay). At `Current`
//! that is the set the autocommit handlers (`execute_columnar_delete` /
//! `execute_columnar_update`) match against.

use nodedb_physical::physical_plan::UpdateValue;
use nodedb_types::value::Value;

use super::stage_columnar_overlay::StageColumnarWriteScope;
use super::stage_columnar_resolve::{ResolvedBlockUpdate, moves_a_row};
use super::stage_returning::StageReturning;
use crate::bridge::envelope::{ErrorCode, Response};
use crate::bridge::scan_filter::{ScanFilter, decode_scan_filters};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::columnar_read::block_predicates::block_predicates;
use crate::data::executor::handlers::columnar_read::convert::row_to_value;
use crate::data::executor::handlers::columnar_read::filter::row_matches_filters;
use crate::data::executor::handlers::columnar_resolve::CurrentColumnarRow;
use crate::data::executor::handlers::columnar_update_prepare::unbound_new_key;
use crate::data::executor::handlers::transaction::overlay::{
    ColumnarMatchedRow, ColumnarOverlayMergeParams,
};
use crate::data::executor::task::ExecutionTask;
use crate::types::{TenantId, TxnId};

/// Routing identity + payload for one staged columnar predicate `DELETE`.
pub(in crate::data::executor) struct StageColumnarDeleteParams<'a> {
    pub task: &'a ExecutionTask,
    pub tid: u64,
    pub txn_id: TxnId,
    pub collection: &'a str,
    pub filter_bytes: &'a [u8],
    /// Compiled row-level-security WRITE predicate carried by the plan,
    /// decided against the pre-image of every row this would remove.
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
    /// The cut BASE is matched at: `None` for the current rows, `Some` for
    /// the block's snapshot ordinal.
    pub system_as_of: Option<i64>,
    pub returning: Option<StageReturning<'a>>,
    pub limit: Option<usize>,
}

/// Routing identity + payload for one staged columnar predicate `UPDATE`.
pub(in crate::data::executor) struct StageColumnarUpdateParams<'a> {
    pub task: &'a ExecutionTask,
    pub tid: u64,
    pub txn_id: TxnId,
    pub collection: &'a str,
    pub filter_bytes: &'a [u8],
    /// Field assignments, the same shape `execute_columnar_update` applies
    /// on the durable path.
    pub updates: &'a [(String, UpdateValue)],
    /// Compiled row-level-security WRITE predicate carried by the plan,
    /// decided against each row's post-image once the assignments are applied.
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
    /// See `StageColumnarDeleteParams::system_as_of`.
    pub system_as_of: Option<i64>,
    pub returning: Option<StageReturning<'a>>,
}

impl CoreLoop {
    /// Stage a columnar predicate `DELETE` at statement time: resolve the
    /// current BASE ∪ OVERLAY matching set and tombstone each affected
    /// surrogate. Returns `{"affected": N}` or `StagedReturningReply` when
    /// `returning` is `Some`.
    pub(in crate::data::executor) fn stage_columnar_delete(
        &mut self,
        params: StageColumnarDeleteParams<'_>,
    ) -> Response {
        let StageColumnarDeleteParams {
            task,
            tid,
            txn_id,
            collection,
            filter_bytes,
            rls_write_check,
            system_as_of,
            returning,
            limit,
        } = params;

        let coll_key = (
            task.request.database_id,
            TenantId::new(tid),
            collection.to_string(),
        );

        if self.is_empty_registered_columnar(&coll_key) {
            if let Err(e) = decode_scan_filters(filter_bytes, "columnar DELETE filter") {
                return self.response_error(task, e);
            }
            return self.stage_columnar_dml_outcome(task, 0, returning, None, &[]);
        }

        let schema = match self.columnar_engine_schema(task, tid, txn_id, collection) {
            Ok(s) => s,
            Err(resp) => return resp,
        };

        let affected_rows = match self.columnar_txn_matching_rows(
            task,
            tid,
            txn_id,
            collection,
            filter_bytes,
            system_as_of,
        ) {
            Ok(mut rows) => {
                if let Some(max) = limit {
                    rows.truncate(max);
                }
                rows
            }
            Err(resp) => return resp,
        };

        // The image a delete is governed by is the row it removes. Decided for
        // the whole matching set before the first tombstone, so a refusal
        // leaves the overlay untouched.
        if !matches!(
            rls_write_check.decision(),
            nodedb_types::WriteGateDecision::AdmitAll
        ) && let Err(response) = self.stage_admit_columnar_rows(
            task,
            rls_write_check,
            affected_rows.iter().map(|(_, row)| row.as_slice()),
            &schema,
            tid,
            collection,
        ) {
            return response;
        }

        let (affected, pre_images) = match self.stage_columnar_delete_rows(
            StageColumnarWriteScope {
                task,
                txn_id,
                coll_key: &coll_key,
                schema: &schema,
            },
            affected_rows,
            returning.is_some(),
        ) {
            Ok(res) => res,
            Err(resp) => return resp,
        };

        self.stage_columnar_dml_outcome(task, affected, returning, Some(&schema), &pre_images)
    }

    /// Stage a columnar predicate `UPDATE` at statement time: resolve the
    /// current BASE ∪ OVERLAY matching set, apply the SET-list to each match,
    /// and record the new body as a staged `Put`. Returns `{"affected": N}` or
    /// `StagedReturningReply` when `returning` is `Some`. An update that moves
    /// a row to another primary key is refused: `ResolvedUpdate` stages it.
    pub(in crate::data::executor) fn stage_columnar_update(
        &mut self,
        params: StageColumnarUpdateParams<'_>,
    ) -> Response {
        let task = params.task;
        let txn_id = params.txn_id;
        let collection = params.collection;
        let returning = params.returning;
        let coll_key = (
            task.request.database_id,
            TenantId::new(params.tid),
            collection.to_string(),
        );
        let resolved = match self.resolve_block_columnar_update(params) {
            Ok(resolved) => resolved,
            Err(resp) => return resp,
        };
        let Some(ResolvedBlockUpdate {
            schema,
            base_rows,
            new_rows,
        }) = resolved
        else {
            return self.stage_columnar_dml_outcome(task, 0, returning, None, &[]);
        };
        // The Control Plane resolves an update that assigns a key column to
        // its rows and their new surrogates before it stages.
        match moves_a_row(&schema, collection, &base_rows, &new_rows) {
            Ok(false) => {}
            Ok(true) => return self.response_error(task, unbound_new_key(collection)),
            Err(e) => return self.response_error(task, e),
        }

        let (affected, post_images) = match self.stage_columnar_update_rows(
            StageColumnarWriteScope {
                task,
                txn_id,
                coll_key: &coll_key,
                schema: &schema,
            },
            &base_rows,
            new_rows,
            returning.is_some(),
        ) {
            Ok(res) => res,
            Err(resp) => return resp,
        };

        self.stage_columnar_dml_outcome(task, affected, returning, Some(&schema), &post_images)
    }

    /// Resolve the CURRENT in-transaction matching set for a columnar
    /// predicate DELETE/UPDATE: committed current rows matching the WHERE
    /// predicate, folded with this transaction's own staged overlay
    /// (tombstones dropped, staged puts/inserts surfaced) via
    /// [`Self::merge_overlay_into_columnar_scan`]. Returns each affected row's
    /// `(surrogate, schema-ordered values)`.
    ///
    /// Mirrors `execute_columnar_delete` / `execute_columnar_update`: the base
    /// set is every current row, flushed and in the memtable (the same scope
    /// the durable handlers mutate), so the staged affected set matches
    /// exactly what COMMIT replay applies.
    pub(super) fn columnar_txn_matching_rows(
        &self,
        task: &ExecutionTask,
        tid: u64,
        txn_id: TxnId,
        collection: &str,
        filter_bytes: &[u8],
        system_as_of: Option<i64>,
    ) -> Result<Vec<(u32, Vec<Value>)>, Response> {
        let schema = self.columnar_engine_schema(task, tid, txn_id, collection)?;

        let filter_predicates: Vec<ScanFilter> = if filter_bytes.is_empty() {
            Vec::new()
        } else {
            match zerompk::from_msgpack(filter_bytes) {
                Ok(f) => f,
                Err(e) => {
                    return Err(self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: format!("columnar predicate DML: malformed filters: {e}"),
                        },
                    ));
                }
            }
        };

        let coll_key = (
            task.request.database_id,
            TenantId::new(tid),
            collection.to_string(),
        );

        // BASE: the rows visible at `system_as_of` (the block's snapshot, or
        // the current rows), flushed and in the memtable, matching the
        // predicate, carried as the shared `ColumnarMatchedRow` tuple the
        // overlay merge consumes. A missing engine visits no row, so the only
        // affected rows are overlay-only staged inserts, which the merge
        // appends below.
        let mut matched: Vec<ColumnarMatchedRow> = Vec::new();
        let crs = self.crs_context();
        // A stored row reads the backfill of each column the transaction added.
        let pending_cells = match self.columnar_pending_layout(&coll_key, Some(txn_id)) {
            Ok(layout) => layout.map(|(_, cells)| cells).unwrap_or_default(),
            Err(e) => return Err(self.response_error(task, e)),
        };
        // The engine's blocks hold no pending column, so no block predicate
        // names one. The row filter below decides such a predicate.
        let engine_columns = schema.columns.len().saturating_sub(pending_cells.len());
        let mut predicates = block_predicates(&schema, &filter_predicates, &[]);
        predicates.retain(|p| p.col_idx < engine_columns);
        let base = self.for_each_columnar_row_at(
            &coll_key,
            system_as_of,
            &predicates,
            "columnar_txn_dml_resolve",
            |row| {
                let CurrentColumnarRow {
                    surrogate,
                    mut values,
                } = row;
                values.extend_from_slice(&pending_cells);
                if !filter_predicates.is_empty()
                    && !row_matches_filters(&values, &schema, &filter_predicates, &crs)?
                {
                    return Ok(());
                }
                let obj = row_to_value(&values, &schema);
                matched.push((surrogate, values, obj));
                Ok(())
            },
        );
        if let Err(e) = base {
            return Err(self.response_error(task, e));
        }

        // Fold the transaction's own staged writes into the base set: drops
        // tombstoned surrogates, re-checks staged puts against the predicate,
        // and appends overlay-only staged inserts that now match — so a row
        // this txn just inserted (or an earlier staged update moved into the
        // predicate) is affected too.
        if let Err(e) = self.merge_overlay_into_columnar_scan(
            ColumnarOverlayMergeParams {
                txn_id,
                coll_key: &coll_key,
                schema: &schema,
                projection: &[],
                filter_predicates: &filter_predicates,
                rls_predicates: &[],
                computed_cols: &[],
                all_versions: false,
            },
            &mut matched,
        ) {
            return Err(self.response_error(task, e));
        }

        Ok(matched
            .into_iter()
            .filter_map(|(surrogate, row, _)| surrogate.map(|s| (s.0, row)))
            .collect())
    }
}
