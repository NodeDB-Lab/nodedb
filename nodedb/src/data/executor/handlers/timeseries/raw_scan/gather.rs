// SPDX-License-Identifier: BUSL-1.1

//! The committed timeseries row source: the live memtable, then every
//! flushed partition in the time range. Shared by the raw scan and by the
//! generic collection scan (`scan_collection`), so both read the same rows.

use crate::bridge::envelope::Priority;
use crate::bridge::scan_filter::ScanFilter;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::deadline::DeadlineCheck;
use crate::data::executor::handlers::timeseries::partition_read::PartitionIo;
use crate::data::executor::task::ExecutionTask;
use crate::engine::timeseries::columnar_agg::timestamp_range_filter;
use crate::types::{DatabaseId, TenantId};

use std::cell::Cell;

use crate::data::executor::handlers::scan_budget::RowBudget;

use super::partition_scan::{PartitionScan, ScanDeadline, charge_ts_row, scan_partitions};
use super::row_form::TsRowForm;

/// Inputs to [`CoreLoop::gather_ts_rows`].
pub(in crate::data::executor) struct TsGatherParams<'a> {
    pub database_id: DatabaseId,
    pub tid: TenantId,
    pub collection: &'a str,
    /// Inclusive `(min_ms, max_ms)` bounds on the time key.
    pub time_range: (i64, i64),
    /// WHERE predicates; empty admits every row.
    pub filter_predicates: &'a [ScanFilter],
    /// The caller's read policy; empty admits every row.
    pub rls_predicates: &'a [ScanFilter],
    /// Row ceiling: a real `LIMIT`, or `usize::MAX`.
    pub limit: usize,
    /// The scan byte budget each kept row's encoded size is charged to. A
    /// total past it is `ResourcesExhausted`, never a prefix. `0` disables
    /// the bound.
    pub budget_bytes: usize,
    /// The row versions the read sees. A partition a TRUNCATE ended at or
    /// below the cut is not read.
    pub cut: nodedb_columnar::VersionCut,
    /// The request the rows answer, whose deadline and priority the read
    /// takes. `None` is internal work with no deadline, at normal priority.
    pub task: Option<&'a ExecutionTask>,
}

impl CoreLoop {
    /// Committed rows of a timeseries collection: memtable rows, then rows
    /// of every flushed partition in the time range the cut sees, each
    /// admitted by the
    /// WHERE predicates and then the read policy, up to `limit`. Predicates
    /// read the stored `_ts_system` ordinal. Each admitted row then renders
    /// its system time ([`TsRowForm::render_system_time`]).
    ///
    /// `R` is the form each row takes: an `rmpv::Value` map for a client's
    /// raw scan, a [`super::row_form::TypedTsRow`] for the collection scan.
    ///
    /// A registered partition whose directory is missing is an error: the
    /// rows it holds are part of the answer.
    pub(in crate::data::executor) fn gather_ts_rows<R: TsRowForm>(
        &self,
        p: TsGatherParams<'_>,
    ) -> crate::Result<Vec<R>> {
        let crs = self.crs_context();
        let TsGatherParams {
            database_id,
            tid,
            collection,
            time_range,
            filter_predicates,
            rls_predicates,
            limit,
            budget_bytes,
            cut,
            task,
        } = p;
        let budget_cell = Cell::new(RowBudget::new(budget_bytes));
        let budget = (budget_bytes != 0).then_some(&budget_cell);
        let deadline_check = task.map(DeadlineCheck::for_task);
        let deadline = task
            .zip(deadline_check.as_ref())
            .map(|(task, check)| ScanDeadline {
                check,
                request_id: task.request_id(),
            });
        let has_filters = !filter_predicates.is_empty();
        let key = (database_id, tid, collection.to_string());
        let mut results: Vec<R> = Vec::new();
        // A transaction that added a column reads it on every committed row
        // as its backfill. Every other read sees the committed columns only.
        let txn = task.and_then(|task| task.request.txn_id);
        let widened = self.ts_txn_memtable(&key, txn)?;

        // 1. Live memtable.
        if let Some(mt) = widened
            .as_ref()
            .or_else(|| self.columnar_memtables.get(&key))
            && !mt.is_empty()
        {
            let schema = mt.schema();
            let timestamps = mt.column(schema.timestamp_idx).as_timestamps().values();
            let indices = timestamp_range_filter(timestamps, time_range.0, time_range.1);

            let (filtered_indices, need_row_filter) = if has_filters {
                let row_count = mt.row_count() as usize;
                if let Some(bitmask) =
                    crate::data::executor::handlers::columnar_filter::eval_filters_bitmask(
                        mt,
                        filter_predicates,
                        row_count,
                    )
                {
                    (
                        nodedb_query::simd_filter::bitmask_to_indices(&bitmask),
                        false,
                    )
                } else {
                    match crate::data::executor::handlers::columnar_filter::eval_filters_sparse(
                        mt,
                        filter_predicates,
                        &indices,
                    ) {
                        Some(mask) => (
                            crate::data::executor::handlers::columnar_filter::apply_mask(
                                &indices, &mask,
                            ),
                            false,
                        ),
                        None => (indices, true),
                    }
                }
            } else {
                (indices, false)
            };

            let columns: Vec<_> = schema
                .columns
                .iter()
                .enumerate()
                .map(|(i, (name, ty))| (i, name, ty, mt.column(i)))
                .collect();
            for &idx in &filtered_indices {
                if results.len() >= limit {
                    break;
                }
                // Safe point: a row boundary. The check reads the clock once
                // per stride.
                if let Some(deadline) = deadline
                    && deadline.check.expired()
                {
                    return Err(deadline.exceeded());
                }
                let mut row = R::from_memtable(mt, &columns, idx as usize)?;
                // The WHERE predicates the typed columns could not decide,
                // then the read policy, before the row takes a limit slot.
                let where_predicates: &[ScanFilter] = if need_row_filter {
                    filter_predicates
                } else {
                    &[]
                };
                if !row.admitted(where_predicates, rls_predicates, &crs)? {
                    continue;
                }
                row.render_system_time();
                charge_ts_row(budget, &row)?;
                results.push(row);
            }
        }

        // 2. Flushed partitions.
        if let Some(registry) = self.ts_registries.get(&key) {
            let query_range = nodedb_types::timeseries::TimeRange::new(time_range.0, time_range.1);
            let partition_dirs: Vec<std::path::PathBuf> = registry
                .query_partitions(&query_range, cut)
                .iter()
                .map(|entry| {
                    super::super::paths::ts_collection_dir(
                        &self.data_dir,
                        database_id.as_u64(),
                        tid.as_u64(),
                        collection,
                    )
                    .join(&entry.dir_name)
                })
                .collect();
            if let Some(missing) = partition_dirs.iter().find(|dir| !dir.exists()) {
                return Err(crate::Error::SegmentCorrupted {
                    detail: format!(
                        "timeseries collection '{collection}': registered partition {} is missing",
                        missing.display()
                    ),
                });
            }
            let remaining = limit.saturating_sub(results.len());
            if remaining > 0 && !partition_dirs.is_empty() {
                let quarantine = self.ts_partition_quarantine(database_id, tid, collection);
                let added = self.ts_read_columns(&key, txn)?;
                let partition_rows = scan_partitions(
                    &partition_dirs,
                    &PartitionScan {
                        time_range,
                        limit: remaining,
                        filter_predicates,
                        has_filters,
                        rls_predicates,
                        kek: self.segment_keks.ts_segment_kek.as_ref(),
                        quarantine: quarantine.as_ref(),
                        io: Some(PartitionIo {
                            reader: &self.uring_reader,
                            priority: task.map_or(Priority::Normal, |task| task.request.priority),
                            metrics: &self.io_metrics,
                        }),
                        deadline,
                        budget,
                        added: &added,
                    },
                    &crs,
                )?;
                results.extend(partition_rows.into_iter().map(|mut row: R| {
                    row.render_system_time();
                    row
                }));
                results.truncate(limit);
            }
        }

        Ok(results)
    }
}
