// SPDX-License-Identifier: BUSL-1.1

//! The rows a spatial read refines: each row's current version, or its
//! version visible at a system-time cut.
//!
//! A document collection keeps its rows in the sparse store, keyed by the
//! hex surrogate the R-tree reverse map records. A columnar-family
//! collection keeps them in columnar, keyed by the user `id` column. Both
//! forms normalise to standard msgpack maps.

use std::collections::HashMap;

use nodedb_columnar::VersionCut;

use crate::bridge::envelope::ErrorCode;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::deadline::DeadlineCheck;
use crate::data::executor::handlers::scan_budget::RowBudget;
use crate::data::executor::handlers::scan_budget_rows::BudgetedScan;
use crate::data::executor::row_shape::sparse_row_to_native_doc;
use crate::engine::sparse::btree_versioned::VersionedScanParams;

/// The bodies of one spatial read's candidates, read lazily: the sparse
/// store per row, and a columnar collection once for the whole read.
pub(super) struct CandidateBodies<'a> {
    pub database_id: u64,
    pub tid: u64,
    pub collection: &'a str,
    /// The system-time ordinal the read sees. `None` reads the current
    /// version.
    pub at: Option<i64>,
    /// The columnar id → document map, built on the first candidate the
    /// sparse store does not hold.
    pub columnar: Option<HashMap<String, Vec<u8>>>,
}

impl CoreLoop {
    /// The rows of `collection` a full spatial scan reads: every row at its
    /// current version, or at its version visible at `at`.
    ///
    /// Each kept row charges its id bytes plus its row bytes to
    /// `budget_bytes`. A total past it is `ResourcesExhausted`, never a
    /// prefix. `0` disables the bound.
    ///
    /// A timeseries collection reads the rows whose `_ts_system` ordinal is
    /// at or below `at`.
    pub(super) fn spatial_scan_rows(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        budget_bytes: usize,
        at: Option<i64>,
        deadline: &DeadlineCheck,
    ) -> crate::Result<Vec<(String, Vec<u8>)>> {
        let Some(at) = at else {
            return self.scan_collection_within_budget(BudgetedScan {
                database_id,
                tenant_id: tid,
                collection,
                rls_filters: &[],
                filters: &[],
                budget_bytes,
                deadline,
            });
        };
        let mut budget = RowBudget::new(budget_bytes);
        let charge_all = |budget: &mut RowBudget, rows: &[(String, Vec<u8>)]| {
            rows.iter().try_for_each(|(id, row)| {
                budget.charge_row(id, row).map_err(crate::Error::DataPlane)
            })
        };
        // The timeseries and columnar reads at a cut materialize their rows
        // whole, so the charge runs over the read result.
        if self.is_timeseries_collection(database_id, tid, collection) {
            let rows =
                self.scan_timeseries_docs_at(database_id, tid, collection, usize::MAX, Some(at))?;
            charge_all(&mut budget, &rows)?;
            return Ok(rows);
        }
        let engine_key = (
            nodedb_types::DatabaseId::new(database_id),
            crate::types::TenantId::new(tid),
            collection.to_string(),
        );
        if self.columnar_engines.contains_key(&engine_key) {
            let rows =
                self.scan_columnar(database_id, tid, collection, usize::MAX, VersionCut::At(at))?;
            charge_all(&mut budget, &rows)?;
            return Ok(rows);
        }
        // A sparse read visits one stored row at a time, so it stops at the
        // row that passes the budget.
        let format = self.sparse_body_format(engine_key.0, engine_key.1, collection);
        let identity_column = self.identity_column(database_id, tid, collection);
        let mut rows = Vec::new();
        self.sparse.versioned_visit_as_of(
            VersionedScanParams {
                database_id,
                tenant: tid,
                coll: collection,
                sys_cutoff: Some(at),
                valid_at_ms: None,
                limit: usize::MAX,
            },
            None,
            &|| false,
            |key, raw| {
                if deadline.expired() {
                    return Err(crate::Error::DataPlane(ErrorCode::DeadlineExceeded));
                }
                let row =
                    sparse_row_to_native_doc(key, raw, format.as_format_ref(), &identity_column)?;
                budget
                    .charge_row(&row.0, &row.1)
                    .map_err(crate::Error::DataPlane)?;
                rows.push(row);
                Ok(true)
            },
        )?;
        Ok(rows)
    }

    /// The body of candidate `doc_id` the read of `bodies` sees, normalised
    /// to a msgpack map. `None` when the row has no version the read sees.
    ///
    /// A document id that parses as a storage key is read from the sparse
    /// store. Any other id, or one the sparse store does not hold, is a
    /// columnar-family row's `id`, read from the columnar map. The R-tree
    /// indexes the rows of these two stores only.
    pub(super) fn spatial_candidate_body(
        &self,
        bodies: &mut CandidateBodies<'_>,
        doc_id: &str,
    ) -> crate::Result<Option<Vec<u8>>> {
        let CandidateBodies {
            database_id,
            tid,
            collection,
            at,
            ..
        } = *bodies;
        if let Some(key) = nodedb_types::StorageKey::parse(doc_id) {
            let raw = match at {
                // At its current version, so a bitemporal collection resolves.
                None => self.current_row_body(database_id, tid, collection, &key)?,
                Some(at) => self.sparse.versioned_get_as_of(
                    database_id,
                    tid,
                    collection,
                    &key,
                    Some(at),
                    None,
                )?,
            };
            if let Some(raw) = raw {
                let format = self.sparse_body_format(
                    nodedb_types::DatabaseId::new(database_id),
                    crate::types::TenantId::new(tid),
                    collection,
                );
                let identity_column = self.identity_column(database_id, tid, collection);
                let (_, doc) =
                    sparse_row_to_native_doc(&key, &raw, format.as_format_ref(), &identity_column)?;
                return Ok(Some(doc));
            }
        }
        if bodies.columnar.is_none() {
            let cut = at.map_or(VersionCut::Current, VersionCut::At);
            let rows = self.scan_columnar(database_id, tid, collection, usize::MAX, cut)?;
            bodies.columnar = Some(rows.into_iter().collect());
        }
        Ok(bodies
            .columnar
            .as_ref()
            .and_then(|rows| rows.get(doc_id))
            .cloned())
    }
}
