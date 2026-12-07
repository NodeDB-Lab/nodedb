// SPDX-License-Identifier: BUSL-1.1

//! Every row of a collection, read under the scan byte budget.
//!
//! The read streams the collection one row at a time. Each row that passes
//! the filters is charged to a [`RowBudget`] before it is kept. The charge
//! that passes the budget fails the read with `ResourcesExhausted`. So the
//! read returns every row that passes, or it fails.

use crate::bridge::envelope::ErrorCode;
use crate::bridge::scan_filter::{ScanFilter, decode_scan_filters};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::deadline::DeadlineCheck;
use crate::data::executor::handlers::scan_budget::RowBudget;

/// One MessagePack `Vec<ScanFilter>` set a kept row passes, and the name an
/// error gives the set when it does not decode.
pub(in crate::data::executor) struct FilterSet<'a> {
    pub bytes: &'a [u8],
    pub context: &'a str,
}

/// Inputs of [`CoreLoop::scan_collection_within_budget`].
pub(in crate::data::executor) struct BudgetedScan<'a> {
    pub database_id: u64,
    pub tenant_id: u64,
    pub collection: &'a str,
    /// Row-level security and permission-tree read filters (evaluated
    /// fail-closed before `filters`).
    pub rls_filters: &'a [u8],
    /// The filter sets a kept row passes. A row passes every set.
    pub filters: &'a [FilterSet<'a>],
    /// `QueryTuning::max_scan_result_bytes`. `0` disables the bound.
    pub budget_bytes: usize,
    pub deadline: &'a DeadlineCheck,
}

impl CoreLoop {
    /// Every row of `scan.collection` that passes `scan.rls_filters`
    /// (fail-closed) and `scan.filters`, as `(id, object row)`, in
    /// [`Self::scan_collection`] order.
    ///
    /// Each kept row charges its id bytes plus its row bytes to the budget.
    /// A total past the budget is `ResourcesExhausted`. A filter set that
    /// fails to decode is an error, never an empty set.
    pub(in crate::data::executor) fn scan_collection_within_budget(
        &self,
        scan: BudgetedScan<'_>,
    ) -> crate::Result<Vec<(String, Vec<u8>)>> {
        let rls = decode_scan_filters(scan.rls_filters, "RLS filter")?;
        let mut filters: Vec<ScanFilter> = Vec::new();
        for set in scan.filters {
            filters.extend(decode_scan_filters(set.bytes, set.context)?);
        }
        let crs = self.crs_context();
        let mut budget = RowBudget::new(scan.budget_bytes);
        let mut rows = Vec::new();
        self.scan_collection_for_each(
            scan.database_id,
            scan.tenant_id,
            scan.collection,
            |id, bytes| {
                if scan.deadline.expired() {
                    return Err(crate::Error::DataPlane(ErrorCode::DeadlineExceeded));
                }
                if !ScanFilter::rls_then_where_binary(&rls, &filters, bytes, &crs)? {
                    return Ok(());
                }
                budget
                    .charge_row(id, bytes)
                    .map_err(crate::Error::DataPlane)?;
                rows.push((id.to_string(), bytes.to_vec()));
                Ok(())
            },
        )?;
        Ok(rows)
    }
}
