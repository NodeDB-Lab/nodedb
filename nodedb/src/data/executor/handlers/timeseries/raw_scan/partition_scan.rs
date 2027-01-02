// SPDX-License-Identifier: BUSL-1.1

//! Disk-partition scanning for raw mode.
//!
//! Every partition reads on the core thread. A core owns one shard and one
//! jemalloc arena, and stalls its whole shard while it waits. So it spawns no
//! scan thread and never joins one.
//!
//! A task runs to completion on its core, so a long scan holds the core's
//! other work back. Deadline safe points bound that hold: one before each
//! partition, and one per row stride. An expired scan answers
//! `DeadlineExceeded` and carries no rows.

use std::cell::Cell;

use nodedb_crs::CrsContext;
use nodedb_wal::crypto::WalEncryptionKey;

use crate::bridge::scan_filter::ScanFilter;
use crate::data::executor::deadline::DeadlineCheck;
use crate::data::executor::handlers::scan_budget::RowBudget;
use crate::data::executor::handlers::timeseries::partition_read::{
    PartitionIo, PartitionQuarantine, TsPartitionColumns, account_partition_read,
    partition_corrupt, read_ts_partition_on_core,
};
use crate::engine::timeseries::columnar_agg::timestamp_range_filter;
use crate::engine::timeseries::columnar_memtable::{ColumnData, ColumnType};
use crate::engine::timeseries::schema_evolution::AddedTsColumn;
use crate::types::RequestId;

use super::row_form::TsRowForm;

/// The read path the corruption report names.
const SITE: &str = "timeseries_raw_scan";

/// The read-only inputs every partition scan shares.
#[derive(Clone, Copy)]
pub(super) struct PartitionScan<'a> {
    /// Inclusive `(min_ms, max_ms)` bounds on the time key.
    pub time_range: (i64, i64),
    /// Row ceiling.
    pub limit: usize,
    /// WHERE predicates; applied only when `has_filters` is set.
    pub filter_predicates: &'a [ScanFilter],
    pub has_filters: bool,
    /// The caller's read policy: every row is checked against it before it
    /// counts toward `limit`.
    pub rls_predicates: &'a [ScanFilter],
    /// The core's timeseries segment key.
    pub kek: Option<&'a WalEncryptionKey>,
    /// Where a corrupt partition is charged. `None` when no registry is wired.
    pub quarantine: Option<&'a PartitionQuarantine>,
    /// The core's batched reader. `None` reads each file on its own.
    pub io: Option<PartitionIo<'a>>,
    /// The deadline of the request the scan answers. `None` runs to its end.
    pub deadline: Option<ScanDeadline<'a>>,
    /// The scan byte budget each kept row is charged to, shared with the
    /// memtable pass. `None` charges nothing.
    pub budget: Option<&'a Cell<RowBudget>>,
    /// The columns `ALTER ... ADD COLUMN` added. A partition that predates
    /// one reads it as the column's backfill in every row.
    pub added: &'a [AddedTsColumn],
}

/// Charge kept row `row` to `budget`. Fails with `ResourcesExhausted` once
/// the kept total passes the limit.
pub(super) fn charge_ts_row<R: TsRowForm>(
    budget: Option<&Cell<RowBudget>>,
    row: &R,
) -> crate::Result<()> {
    let Some(cell) = budget else {
        return Ok(());
    };
    let mut kept = cell.get();
    let charged = kept.charge(row.budget_bytes()?);
    cell.set(kept);
    charged.map_err(crate::Error::DataPlane)
}

/// The deadline a scan checks, and the request its error names.
#[derive(Clone, Copy)]
pub(super) struct ScanDeadline<'a> {
    pub check: &'a DeadlineCheck,
    pub request_id: RequestId,
}

impl ScanDeadline<'_> {
    /// The error of an expired scan.
    pub(super) fn exceeded(&self) -> crate::Error {
        if self.check.error_code() == crate::bridge::envelope::ErrorCode::QueryCancelled {
            crate::Error::QueryCancelled {
                request_id: self.request_id,
            }
        } else {
            crate::Error::DeadlineExceeded {
                request_id: self.request_id,
            }
        }
    }
}

/// Scan disk partitions on this core, in the time order the registry lists
/// them, up to `limit` rows. Rows of several partitions come back sorted by
/// timestamp: late rows make partitions overlap.
///
/// `Err` when a partition is corrupt, a stored time cell cannot be read as
/// its column's instant, a predicate expression divides by zero, or the
/// request's deadline passes.
pub(super) fn scan_partitions<R: TsRowForm>(
    partition_dirs: &[std::path::PathBuf],
    scan: &PartitionScan<'_>,
    crs: &CrsContext<'_>,
) -> crate::Result<Vec<R>> {
    let limit = scan.limit;
    let mut results: Vec<(i64, R)> = Vec::new();
    for dir in partition_dirs {
        if results.len() >= limit {
            break;
        }
        // Safe point: a partition boundary, before its files are read.
        if let Some(deadline) = scan.deadline
            && deadline.check.expired_now()
        {
            return Err(deadline.exceeded());
        }
        let remaining = PartitionScan {
            limit: limit - results.len(),
            ..*scan
        };
        let rows = account_partition_read(
            scan.quarantine,
            dir,
            scan_one_partition(dir, &remaining, crs),
        )?;
        results.extend(rows);
    }
    if partition_dirs.len() > 1 {
        results.sort_by_key(|(time, _)| *time);
    }
    Ok(results.into_iter().map(|(_, row)| row).collect())
}

/// Scan a single disk partition, returning its rows in form `R`, each with
/// the millisecond of its designated time column.
///
/// The WHERE predicates run on the typed columns when the evaluator can
/// lower them and per row otherwise. The read policy runs per row after
/// them, before the row counts toward `limit`. `Err` when a stored time
/// cell cannot be read as its column's instant or a predicate expression
/// divides by zero.
fn scan_one_partition<R: TsRowForm>(
    part_dir: &std::path::Path,
    scan: &PartitionScan<'_>,
    crs: &CrsContext<'_>,
) -> crate::Result<Vec<(i64, R)>> {
    let PartitionScan {
        time_range,
        limit,
        filter_predicates,
        has_filters,
        rls_predicates,
        kek,
        quarantine: _,
        io,
        deadline,
        budget,
        added,
    } = *scan;
    // A partition that does not read refuses the scan. Skipping it would
    // answer without the partition's rows.
    let mut partition = read_ts_partition_on_core(part_dir, SITE, kek, io)?;
    partition.widen(added)?;
    let TsPartitionColumns {
        schema,
        columns: col_data,
        sym_dicts,
    } = partition;
    let all_col_names: Vec<String> = schema.columns.iter().map(|(n, _)| n.clone()).collect();

    let Some(ColumnData::Timestamp(timestamps)) =
        col_data.get(schema.timestamp_idx).and_then(|d| d.as_ref())
    else {
        return Err(partition_corrupt(
            part_dir,
            "column",
            SITE,
            format!(
                "time column index {} holds no time cells",
                schema.timestamp_idx
            ),
        ));
    };
    let timestamps = timestamps.values();
    let indices = timestamp_range_filter(timestamps, time_range.0, time_range.1);

    let schema_vec: Vec<(String, ColumnType)> = schema.columns.clone();
    let part_src = crate::data::executor::handlers::columnar_filter::PartitionColumns {
        schema: &schema_vec,
        columns: &col_data,
        sym_dicts: &sym_dicts,
    };

    // `row_filters` carries the WHERE predicates only when the typed-column
    // evaluator could not lower them, so they still apply per row instead
    // of being dropped.
    let row_count = timestamps.len();
    let (filtered_indices, row_filters): (Vec<u32>, &[ScanFilter]) = if has_filters {
        if let Some(bitmask) =
            crate::data::executor::handlers::columnar_filter::eval_filters_bitmask(
                &part_src,
                filter_predicates,
                row_count,
            )
        {
            (nodedb_query::simd_filter::bitmask_to_indices(&bitmask), &[])
        } else {
            match crate::data::executor::handlers::columnar_filter::eval_filters_sparse(
                &part_src,
                filter_predicates,
                &indices,
            ) {
                Some(mask) => (
                    crate::data::executor::handlers::columnar_filter::apply_mask(&indices, &mask),
                    &[],
                ),
                None => (indices, filter_predicates),
            }
        }
    } else {
        (indices, &[])
    };

    let mut rows = Vec::with_capacity(filtered_indices.len().min(limit));
    for &idx in &filtered_indices {
        let Some(&time) = timestamps.get(idx as usize) else {
            break;
        };
        if rows.len() >= limit {
            break;
        }
        // Safe point: a row boundary. The check reads the clock once per stride.
        if let Some(deadline) = deadline
            && deadline.check.expired()
        {
            return Err(deadline.exceeded());
        }
        let row = R::from_partition(part_dir, &schema_vec, &col_data, &sym_dicts, idx as usize)?;
        if !row.admitted(row_filters, rls_predicates, crs)? {
            continue;
        }
        charge_ts_row(budget, &row)?;
        rows.push((time, row));
    }

    // Release page cache for this partition.
    crate::data::io::fadvise::release_partition_columns(part_dir, &all_col_names);

    Ok(rows)
}

#[cfg(test)]
#[path = "partition_scan_tests.rs"]
mod tests;
