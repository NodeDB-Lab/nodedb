// SPDX-License-Identifier: BUSL-1.1

//! The columnar base scan entry point.

use std::cell::Cell;

use nodedb_types::Surrogate;
use nodedb_types::value::Value;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::bridge::expr_eval::ComputedColumn;
use crate::bridge::scan_filter::ScanFilter;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::columnar_read::bitemporal::bitemporal_row_visible;
use crate::data::executor::handlers::columnar_read::convert::row_to_projected_value;
use crate::data::executor::handlers::columnar_read::filter::{
    decode_rls_filters, row_matches_filters_and_policy,
};
use crate::data::executor::handlers::columnar_read::scan_flushed::{
    FlushedScanCtx, charge_columnar_row,
};
use crate::data::executor::handlers::scan_budget::RowBudget;
use crate::data::executor::handlers::transaction::overlay::{
    ColumnarMatchedRow, ColumnarOverlayMergeParams,
};
use crate::data::executor::response_codec;
use crate::data::executor::task::ExecutionTask;

use nodedb_columnar::VersionCut;

use super::block_skip::memtable_block_skipped;
use super::order::order_matched;
use super::params::ColumnarScanParams;

impl CoreLoop {
    /// Execute a base columnar scan: flushed segments first, then the live
    /// memtable. Each row passes the read's version cut
    /// (`MutationEngine::row_visible`): one delete-bitmap probe for a current
    /// read, a stamp check for a read at an ordinal. Surrogates are not
    /// stored in segment bytes but are retained in the in-memory
    /// `columnar_flushed_surrogates` sidecar (lockstep with the segment-bytes
    /// map); when a prefilter is active, flushed rows are filtered per-row by
    /// surrogate membership exactly like the live-memtable phase. See
    /// `scan_normalize::scan_columnar` for the parallel read path — keep both
    /// in sync on segment-iteration changes.
    ///
    /// Every result row is a `Value::Object` built by
    /// `row_to_projected_value` and encoded by `encode_native_rows`, so each
    /// cell keeps its declared type from either phase: a `DECIMAL` or `UUID`
    /// cell a join, aggregate or gather reads matches the same value read
    /// from a native stored row, and a `TIMESTAMP` / `TIMESTAMPTZ` cell stays
    /// a typed instant. The public boundary renders them.
    pub(in crate::data::executor) fn execute_columnar_scan(
        &mut self,
        task: &ExecutionTask,
        params: ColumnarScanParams<'_>,
    ) -> Response {
        self.execute_columnar_scan_naming(task, params, None)
    }

    /// [`Self::execute_columnar_scan`], appending to `surrogates` the stored
    /// surrogate of each row the response holds, in row order.
    pub(in crate::data::executor) fn execute_columnar_scan_naming(
        &mut self,
        task: &ExecutionTask,
        params: ColumnarScanParams<'_>,
        surrogates: Option<&mut Vec<Option<Surrogate>>>,
    ) -> Response {
        let crs = self.crs_context();
        let ColumnarScanParams {
            collection,
            projection,
            limit,
            filters,
            rls_filters,
            sort_keys,
            system_time,
            valid_at_ms,
            prefilter,
            computed_columns,
            txn_id,
        } = params;

        let all_versions = system_time.is_all_versions();
        // The row versions the read sees: `Current` the newest of each key,
        // a point-in-time scope the versions visible at its ordinal, and
        // AS OF SYSTEM TIME NULL every retained version. Every collection
        // keeps versions, bitemporal or not.
        let cut = VersionCut::of_scope(system_time);
        let system_as_of = cut.ordinal();

        let computed_cols: Vec<ComputedColumn> = if !computed_columns.is_empty() {
            match zerompk::from_msgpack(computed_columns) {
                Ok(cols) => cols,
                Err(e) => {
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: format!("computed_columns decode: {e}"),
                        },
                    );
                }
            }
        } else {
            Vec::new()
        };
        // The read policy is decoded before any row is read: a payload the
        // Data Plane cannot decode fails the statement instead of admitting
        // the rows it governs.
        let rls_predicates: Vec<ScanFilter> = match decode_rls_filters(rls_filters) {
            Ok(p) => p,
            Err(e) => return self.response_error(task, e),
        };
        // A no-LIMIT SQL `SELECT * FROM <columnar>` or `<spatial>` arrives as
        // `limit == usize::MAX`, and the budget bound applies to it. `LIMIT 0`
        // arrives as `0` and returns no rows.
        //
        // Such a scan charges each matched row's encoded projection to the
        // byte budget. A scan past it is `ResourcesExhausted`, never a prefix.
        let scan_budget_bytes = self.effective_scan_budget_bytes();
        let unbounded = limit == usize::MAX;
        let budget_cell = Cell::new(RowBudget::new(scan_budget_bytes));
        let budget = (unbounded && scan_budget_bytes != 0).then_some(&budget_cell);

        // Scan-quiesce gate.
        let _scan_guard =
            match self.acquire_scan_guard(task, task.request.tenant_id.as_u64(), collection) {
                Ok(g) => g,
                Err(resp) => return resp,
            };

        let engine_key = (
            task.request.database_id,
            task.request.tenant_id,
            collection.to_string(),
        );

        let engine = match self.columnar_engines.get(&engine_key) {
            Some(e) => e,
            None => {
                // Empty result for missing collection.
                return match response_codec::encode_native_rows(&[]) {
                    Ok(payload) => self.response_with_payload(task, payload),
                    Err(e) => self.response_error(task, ErrorCode::from(e)),
                };
            }
        };

        // A transaction that added a column reads it on every row. A stored
        // row reads the column's backfill, a staged row carries its own value.
        // Only the transaction that added the column sees it.
        let pending = match self.columnar_pending_layout(&engine_key, txn_id) {
            Ok(pending) => pending,
            Err(e) => return self.response_error(task, e),
        };
        let schema = pending.as_ref().map_or(engine.schema(), |(wide, _)| wide);
        let pending_cells: &[Value] = pending
            .as_ref()
            .map_or(&[][..], |(_, cells)| cells.as_slice());

        let filter_predicates: Vec<ScanFilter> = if !filters.is_empty() {
            match zerompk::from_msgpack(filters) {
                Ok(f) => f,
                Err(e) => {
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: format!("malformed scan filters: {e}"),
                        },
                    );
                }
            }
        } else {
            Vec::new()
        };

        // Collect matched rows as (surrogate, row_values, projected object)
        // triples. The raw `Vec<Value>` is kept for sort-key comparison — the
        // projected object is emitted only after ORDER BY + limit are
        // applied. When no sort is requested the limit is enforced inside the
        // loop so the whole memtable is not materialised. The limit counts
        // rows that pass every predicate, so a row the WHERE clause or the
        // read policy excludes never consumes a slot.
        let mut matched: Vec<ColumnarMatchedRow> = Vec::new();
        // Resolve hidden bitemporal column positions once; `None` means
        // the collection is not bitemporal, so the per-row filter is a
        // no-op regardless of `system_as_of` / `valid_at_ms` values.
        let ts_system_idx = schema.ts_system_idx();
        let ts_valid_from_idx = schema.ts_valid_from_idx();
        let ts_valid_until_idx = schema.ts_valid_until_idx();
        // Block-boundary prefilter: skip the whole live memtable before any
        // row decoding when no recorded surrogate can be in the bitmap.
        let block_skipped = prefilter
            .is_some_and(|bitmap| memtable_block_skipped(bitmap, engine.memtable_surrogates()));

        // Deadline safe points for this scan: the phase boundary below, every
        // 1024th memtable row, and the stage boundary after the sort. The
        // flushed-segment pass in phase 1 runs to completion once entered, so a
        // statement is bounded to at most one such pass beyond its deadline.
        let deadline = crate::data::executor::deadline::DeadlineCheck::for_task(task);

        // When the merged transaction overlay stages rows of this collection,
        // a staged delete or update can drop or alter base rows, so the base
        // scan cannot stop early at `limit`. The post-merge `.take(limit)`
        // caps the final output.
        let coll_key = (
            task.request.database_id,
            task.request.tenant_id,
            collection.to_string(),
        );
        let base_limit =
            if system_time.merges_txn_overlay() && self.txn_stages_collection(txn_id, &coll_key) {
                usize::MAX
            } else {
                limit
            };

        // ── Phase 1: flushed segments ───────────────────────────────────────
        // Read rows that were drained from the memtable during prior flushes.
        // These rows are older than anything in the current memtable.
        //
        // Surrogate note: surrogates are not serialised into segment bytes, but
        // they ARE retained in the in-memory `columnar_flushed_surrogates`
        // sidecar (kept in lockstep with `columnar_flushed_segments`). When a
        // surrogate prefilter is active we therefore scan flushed segments and
        // apply a per-row membership test below, mirroring the live-memtable
        // phase. See the method-level doc comment for the full rationale.
        if let Err(e) = self.scan_flushed_columnar_segments(
            FlushedScanCtx {
                collection,
                engine_key: &engine_key,
                schema,
                projection,
                limit: base_limit,
                sort_keys,
                filter_predicates: &filter_predicates,
                rls_predicates: &rls_predicates,
                prefilter,
                computed_cols: &computed_cols,
                all_versions,
                system_as_of,
                valid_at_ms,
                ts_system_idx,
                ts_valid_from_idx,
                ts_valid_until_idx,
                cut,
                budget,
            },
            &mut matched,
        ) {
            // `scan_flushed_columnar_segments` returns `crate::Result<()>`,
            // so `e` already carries the real typed error (e.g. a
            // division/modulo-by-zero in `filter_predicates`) — propagate
            // it as-is via `From<crate::Error> for ErrorCode` instead of
            // collapsing it to `Internal`/`XX000`, mirroring
            // `document/read/scan.rs`'s `Err(e) => self.response_error(task, e)`.
            return self.response_error(task, e);
        }

        // Safe point: phase 1 finished and nothing has been emitted, so the
        // statement stops here rather than paying for phase 2 as well.
        if deadline.expired_now() {
            return self.response_error(task, ErrorCode::DeadlineExceeded);
        }

        // ── Phase 2: live memtable ──────────────────────────────────────────
        // Rows still in the active memtable (not yet flushed). Skipped when
        // the flushed pass already filled an unsorted limit; otherwise the
        // loop stops at the limit or the deadline, like the flushed pass.
        if !block_skipped && (!sort_keys.is_empty() || matched.len() < base_limit) {
            for scanned in engine.scan_memtable_versions(cut) {
                let (_, row_surrogate, mut row) = match scanned {
                    Ok(scanned) => scanned,
                    Err(e) => return self.response_error(task, crate::Error::from(e)),
                };
                row.extend_from_slice(pending_cells);
                // Row-boundary prefilter: skip this row when its surrogate is
                // absent from the bitmap. Rows without a recorded surrogate
                // are always included when no prefilter is active; when a
                // prefilter is active they are excluded because the surrogate
                // identity is unknown.
                if let Some(bitmap) = prefilter {
                    match row_surrogate {
                        Some(s) if bitmap.contains(s) => {}
                        _ => continue,
                    }
                }

                if !bitemporal_row_visible(
                    &row,
                    ts_system_idx,
                    ts_valid_from_idx,
                    ts_valid_until_idx,
                    system_as_of,
                    valid_at_ms,
                ) {
                    continue;
                }
                // The query's WHERE predicates, then the caller's read
                // policy: a row the policy excludes is dropped here, before
                // projection, sort, and limit, so a LIMIT counts admitted
                // rows only.
                match row_matches_filters_and_policy(
                    &row,
                    schema,
                    &filter_predicates,
                    &rls_predicates,
                    &crs,
                ) {
                    Ok(true) => {}
                    Ok(false) => continue,
                    Err(e) => {
                        return self.response_error(task, ErrorCode::from(e));
                    }
                }
                let obj = match row_to_projected_value(
                    &row,
                    schema,
                    projection,
                    &computed_cols,
                    all_versions,
                    &crs,
                ) {
                    Ok(v) => v,
                    // `row_to_projected_value` returns `crate::Result<_>`
                    // (unlike `row_matches_filters_and_policy` above) — its only
                    // fallible step is a computed-column expression eval,
                    // and `computed_cols` here is real, not `&[]` like the
                    // DML staging path, so propagate the actual typed error
                    // rather than assuming which one it is.
                    Err(e) => {
                        return self.response_error(task, e);
                    }
                };
                if let Err(e) = charge_columnar_row(budget, &obj) {
                    return self.response_error(task, e);
                }
                matched.push((row_surrogate, row, obj));
                if sort_keys.is_empty() && matched.len() >= base_limit {
                    break;
                }
                // Safe point: a row boundary. `expired` reads the clock once
                // per 1024 rows, so the per-row cost is a decrement.
                if deadline.expired() {
                    break;
                }
            }
            // The loop above stops mid-collection when the deadline passes, so
            // `matched` is a prefix of the answer. Fail the statement rather
            // than return a result set the client cannot tell from a complete
            // one.
            if deadline.tripped() {
                return self.response_error(task, ErrorCode::DeadlineExceeded);
            }
        }

        // In-transaction read-your-own-writes: fold this transaction's staged
        // `ColumnarOp::Insert` rows into the base result. Gated on `txn_id`
        // (autocommit reads never carry one). A current read and a
        // transaction snapshot read merge staged rows. A historical read
        // never sees them, matching the Document engine's overlay merge.
        if let Some(txn_id) = txn_id
            && system_time.merges_txn_overlay()
            && let Err(e) = self.merge_overlay_into_columnar_scan(
                ColumnarOverlayMergeParams {
                    txn_id,
                    coll_key: &coll_key,
                    schema,
                    projection,
                    filter_predicates: &filter_predicates,
                    rls_predicates: &rls_predicates,
                    computed_cols: &computed_cols,
                    all_versions,
                },
                &mut matched,
            )
        {
            // `merge_overlay_into_columnar_scan` returns
            // `crate::Result<()>` (the overlay's own residual-predicate
            // re-check can divide/modulo by zero) — propagate the typed
            // error directly, matching both `document/read/scan.rs`'s
            // generic `self.response_error(task, e)` pattern and
            // `stage_columnar_dml.rs`'s identical call to this same
            // function (`Err(e) => return Err(self.response_error(task, e))`).
            return self.response_error(task, e);
        }

        if let Err(e) = order_matched(
            &mut matched,
            schema,
            sort_keys,
            all_versions,
            ts_system_idx,
            &crs,
        ) {
            return self.response_error(task, e);
        }
        // Safe point: the sort is the one stage whose cost grows with the
        // matched row count, and it has just finished. Nothing is emitted
        // yet, so stopping here costs the client only the error.
        if !sort_keys.is_empty() && deadline.expired_now() {
            return self.response_error(task, ErrorCode::DeadlineExceeded);
        }

        if let Some(surrogates) = surrogates {
            surrogates.extend(matched.iter().take(limit).map(|(s, _, _)| *s));
        }

        let results: Vec<Value> = matched
            .into_iter()
            .take(limit)
            .map(|(_, _, obj)| obj)
            .collect();

        let payload = match response_codec::encode_native_rows(&results) {
            Ok(payload) => payload,
            Err(e) => {
                return self.response_error(task, ErrorCode::from(e));
            }
        };

        // Bound an unbounded (no-LIMIT) scan by the memory budget. The encoded
        // msgpack payload is the authoritative size of the materialized result;
        // surface a deterministic error if it exceeds the budget rather than
        // silently truncating.
        if unbounded
            && crate::data::executor::handlers::scan_budget::budget_exceeded(
                payload.len(),
                scan_budget_bytes,
            )
        {
            return self.response_error(task, ErrorCode::ResourcesExhausted);
        }

        self.response_with_payload(task, payload)
    }

    /// Whether transaction `txn_id` stages a row, a delete or a truncate of
    /// `coll_key`.
    fn txn_stages_collection(
        &self,
        txn_id: Option<crate::types::TxnId>,
        coll_key: &(crate::types::DatabaseId, crate::types::TenantId, String),
    ) -> bool {
        txn_id
            .and_then(|txn_id| self.txn_overlays.get(&txn_id))
            .is_some_and(|overlay| overlay.stages_collection(coll_key))
    }
}

#[cfg(test)]
#[path = "execute_tests.rs"]
mod tests;
