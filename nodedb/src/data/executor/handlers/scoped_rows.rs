// SPDX-License-Identifier: BUSL-1.1

//! Every row of a document collection at one system-time scope, for the
//! handlers that read a whole collection by name: the recursive CTE scan.
//!
//! `Current` reads each row's current version. `AsOf`, `Pinned`, and
//! `TxnSnapshot` read the version visible at the scope's ordinal. `Current`
//! and `TxnSnapshot` fold the reading transaction's staged writes on top.
//! `AllVersions` is refused: a whole-collection read answers one version
//! per row.

use std::ops::ControlFlow;

use nodedb_types::{StorageKey, SystemTimeScope};

use crate::bridge::envelope::ErrorCode;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::scan_budget::{KEY_BYTES, RowBudget};
use crate::data::executor::task::ExecutionTask;
use crate::types::TenantId;

/// One whole-collection read at a scope.
pub(in crate::data::executor) struct ScopedRowsRead<'a> {
    pub tid: u64,
    pub collection: &'a str,
    pub system_time: &'a SystemTimeScope,
    /// `QueryTuning::max_scan_result_bytes`, charged per kept row as its
    /// body plus `KEY_BYTES`. `0` disables the bound.
    pub budget_bytes: usize,
}

impl CoreLoop {
    /// Every row of `read.collection` in key order, each at the version
    /// `read.system_time` selects, with the task's staged writes on top when
    /// the scope merges them.
    ///
    /// Each kept row is charged to the byte budget. A total past it is
    /// `ResourcesExhausted`, so the read returns every row or fails.
    pub(in crate::data::executor) fn scoped_collection_rows(
        &self,
        task: &ExecutionTask,
        read: ScopedRowsRead<'_>,
    ) -> crate::Result<Vec<(StorageKey, Vec<u8>)>> {
        let ScopedRowsRead {
            tid,
            collection,
            system_time,
            budget_bytes,
        } = read;
        let mut budget = RowBudget::new(budget_bytes);
        let database_id = task.request.database_id.as_u64();
        let system_as_of = match system_time {
            SystemTimeScope::Current => None,
            SystemTimeScope::AsOf(_)
            | SystemTimeScope::Pinned { .. }
            | SystemTimeScope::TxnSnapshot { .. } => system_time.as_of_ordinal(),
            SystemTimeScope::AllVersions => {
                return Err(crate::Error::DataPlane(ErrorCode::Unsupported {
                    detail: format!(
                        "AS OF SYSTEM TIME NULL (all-versions) is not supported on a \
                         whole-collection read of '{collection}'"
                    ),
                }));
            }
        };
        let overlay_txn = task
            .request
            .txn_id
            .filter(|_| system_time.merges_txn_overlay());
        let Some(txn_id) = overlay_txn else {
            if system_as_of.is_none() {
                // One stored row in memory at a time, so the read stops at
                // the row that passes the budget.
                let mut rows = Vec::new();
                self.for_each_current_row(database_id, tid, collection, |key, body| {
                    charge_row(&mut budget, body)?;
                    rows.push((*key, body.to_vec()));
                    Ok(ControlFlow::Continue(()))
                })?;
                return Ok(rows);
            }
            let rows = self.rows_where_at(
                database_id,
                tid,
                collection,
                system_as_of,
                &|_: &StorageKey, _: &[u8]| true,
            )?;
            charge_rows(&mut budget, &rows)?;
            return Ok(rows);
        };
        let coll_key = (
            task.request.database_id,
            TenantId::new(tid),
            collection.to_string(),
        );
        let mut rows = self.rows_where_at(
            database_id,
            tid,
            collection,
            system_as_of,
            &|_: &StorageKey, _: &[u8]| true,
        )?;
        self.merge_overlay_into_scan(txn_id, &coll_key, &mut rows, &|_: &StorageKey, _: &[u8]| {
            true
        })?;
        // A staged row the base lacks joins at the end: restore key order.
        rows.sort_unstable_by_key(|(key, _)| *key);
        charge_rows(&mut budget, &rows)?;
        Ok(rows)
    }
}

/// Charge one kept stored row: its body plus its rendered key.
fn charge_row(budget: &mut RowBudget, body: &[u8]) -> crate::Result<()> {
    budget
        .charge(body.len().saturating_add(KEY_BYTES))
        .map_err(crate::Error::DataPlane)
}

/// Charge each kept stored row of `rows`, in order.
fn charge_rows(budget: &mut RowBudget, rows: &[(StorageKey, Vec<u8>)]) -> crate::Result<()> {
    rows.iter()
        .try_for_each(|(_, body)| charge_row(budget, body))
}

#[cfg(test)]
#[path = "scoped_rows_tests.rs"]
mod tests;
