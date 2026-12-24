// SPDX-License-Identifier: BUSL-1.1

//! The rows a spatial read refines: each row's current version, or its
//! version visible at a system-time cut.
//!
//! A document collection keeps its rows in the sparse store, keyed by the
//! hex surrogate the R-tree reverse map records. A columnar-family
//! collection keeps them in columnar, keyed by the primary key
//! (`columnar_spatial_doc_id`). A KV collection keeps them in the KV engine,
//! keyed by the user key, and has no R-tree. All forms normalise to standard
//! msgpack maps.

use nodedb_types::Surrogate;
use nodedb_types::columnar::ColumnarSchema;

use crate::bridge::envelope::ErrorCode;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::deadline::DeadlineCheck;
use crate::data::executor::handlers::columnar_resolve::CurrentColumnarRow;
use crate::data::executor::handlers::columnar_row_key::{columnar_row_pk, columnar_spatial_doc_pk};
use crate::data::executor::handlers::scan_budget::RowBudget;
use crate::data::executor::handlers::scan_budget_rows::BudgetedScan;
use crate::data::executor::row_shape::sparse_row_to_native_doc;
use crate::data::executor::scan_normalize::columnar_row_to_doc;
use crate::engine::sparse::btree_versioned::VersionedScanParams;
use crate::types::TxnId;

/// One row a spatial read refines.
pub(super) struct SpatialRow {
    /// The row's surrogate, `None` for a row that carries none.
    pub surrogate: Option<u32>,
    /// The identity the row renders when it lacks its identity column: a
    /// document row's storage key, or a KV row's user key. `None` for a
    /// columnar-family row.
    pub identity: Option<String>,
    /// A columnar-family row's encoded primary key. `None` for a document or
    /// KV row, which its surrogate names.
    pub pk: Option<Vec<u8>>,
    /// The row as a msgpack map.
    pub body: Vec<u8>,
}

impl SpatialRow {
    /// A row of the store that keys rows by `doc_id`.
    fn stored(doc_id: String, body: Vec<u8>) -> Self {
        Self {
            surrogate: nodedb_types::StorageKey::parse(&doc_id).map(|key| key.surrogate().as_u32()),
            identity: Some(doc_id),
            pk: None,
            body,
        }
    }

    /// A row its store keys by a user value. The text of `id` is never read
    /// as a surrogate.
    pub(super) fn user_keyed(id: String, surrogate: Option<Surrogate>, body: Vec<u8>) -> Self {
        Self {
            surrogate: surrogate.map(|s| s.as_u32()),
            identity: Some(id),
            pk: None,
            body,
        }
    }

    /// A columnar-family row of `schema`.
    fn columnar(schema: &ColumnarSchema, row: CurrentColumnarRow) -> crate::Result<Self> {
        let pk = columnar_row_pk(schema, &row.values);
        let (_, body) = columnar_row_to_doc(schema, row.values)?;
        Ok(Self {
            surrogate: row.surrogate.map(|s| s.as_u32()),
            identity: None,
            pk: Some(pk),
            body,
        })
    }

    /// The bytes that name the row, as the scan budget charges them.
    fn key_len(&self) -> usize {
        let id = self.identity.as_ref().map_or(0, String::len);
        id + self.pk.as_ref().map_or(0, Vec::len)
    }
}

/// Inputs of [`CoreLoop::spatial_scan_rows`].
#[derive(Clone, Copy)]
pub(super) struct SpatialRowRead<'a> {
    pub database_id: u64,
    pub tid: u64,
    pub collection: &'a str,
    /// The scan byte budget. `0` disables the bound.
    pub budget_bytes: usize,
    /// The system-time ordinal the read sees. `None` reads the current
    /// version.
    pub at: Option<i64>,
    /// The transaction whose staged KV writes the read folds in.
    pub overlay_txn: Option<TxnId>,
    pub deadline: &'a DeadlineCheck,
}

/// Which rows the candidates of one spatial read name.
#[derive(Clone, Copy)]
pub(super) struct CandidateRead<'a> {
    pub database_id: u64,
    pub tid: u64,
    pub collection: &'a str,
    /// The system-time ordinal the read sees. `None` reads the current
    /// version.
    pub at: Option<i64>,
}

impl CoreLoop {
    /// The rows of `read.collection` a full spatial scan reads: every row at
    /// its current version, or at its version visible at `read.at`.
    ///
    /// Each kept row charges its key bytes plus its row bytes to
    /// `read.budget_bytes`. A total past it is `ResourcesExhausted`, never a
    /// prefix. `0` disables the bound.
    ///
    /// A timeseries collection reads the rows whose `_ts_system` ordinal is
    /// at or below `read.at`.
    ///
    /// Only a KV read folds staged writes in. The caller merges them for
    /// every other engine.
    pub(super) fn spatial_scan_rows(
        &self,
        read: SpatialRowRead<'_>,
    ) -> crate::Result<Vec<SpatialRow>> {
        let SpatialRowRead {
            database_id,
            tid,
            collection,
            budget_bytes,
            at,
            overlay_txn,
            deadline,
        } = read;
        if self.spatial_reads_kv(database_id, tid, collection, overlay_txn) {
            return self.spatial_kv_rows(&read);
        }
        let mut budget = RowBudget::new(budget_bytes);
        let engine_key = (
            nodedb_types::DatabaseId::new(database_id),
            crate::types::TenantId::new(tid),
            collection.to_string(),
        );
        let timeseries = self.is_timeseries_collection(database_id, tid, collection);
        if !timeseries && let Some(engine) = self.columnar_engines.get(&engine_key) {
            let schema = engine.schema();
            let mut rows = Vec::new();
            self.for_each_columnar_row_at(&engine_key, at, &[], "spatial_read", |row| {
                if deadline.expired() {
                    return Err(crate::Error::DataPlane(ErrorCode::DeadlineExceeded));
                }
                let row = SpatialRow::columnar(schema, row)?;
                budget
                    .charge(row.key_len().saturating_add(row.body.len()))
                    .map_err(crate::Error::DataPlane)?;
                rows.push(row);
                Ok(())
            })?;
            // A current read of an empty engine reads the sparse rows.
            if at.is_some() || !rows.is_empty() {
                return Ok(rows);
            }
        }
        let Some(at) = at else {
            let rows = self.scan_collection_within_budget(BudgetedScan {
                database_id,
                tenant_id: tid,
                collection,
                rls_filters: &[],
                filters: &[],
                budget_bytes,
                deadline,
            })?;
            return Ok(rows
                .into_iter()
                .map(|(id, body)| {
                    if timeseries {
                        SpatialRow::user_keyed(id, None, body)
                    } else {
                        SpatialRow::stored(id, body)
                    }
                })
                .collect());
        };
        // The timeseries read at a cut materializes its rows whole, so the
        // charge runs over the read result.
        if timeseries {
            return self
                .scan_timeseries_docs_at(database_id, tid, collection, usize::MAX, Some(at))?
                .into_iter()
                .map(|(id, body)| {
                    budget
                        .charge_row(&id, &body)
                        .map_err(crate::Error::DataPlane)?;
                    Ok(SpatialRow::user_keyed(id, None, body))
                })
                .collect();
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
                rows.push(SpatialRow::stored(row.0, row.1));
                Ok(true)
            },
        )?;
        Ok(rows)
    }

    /// The row of candidate `doc_id` that `read` sees. `None` when the row
    /// has no version the read sees.
    ///
    /// A document id that parses as a storage key names a row of the sparse
    /// store. A columnar-family row's R-tree key names its row by primary
    /// key. An id of any other form names no row. Each candidate reads one
    /// row, never its whole collection.
    pub(super) fn spatial_candidate_row(
        &self,
        read: CandidateRead<'_>,
        doc_id: &str,
    ) -> crate::Result<Option<SpatialRow>> {
        let CandidateRead {
            database_id,
            tid,
            collection,
            at,
        } = read;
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
            let Some(raw) = raw else {
                return Ok(None);
            };
            let format = self.sparse_body_format(
                nodedb_types::DatabaseId::new(database_id),
                crate::types::TenantId::new(tid),
                collection,
            );
            let identity_column = self.identity_column(database_id, tid, collection);
            let (_, doc) =
                sparse_row_to_native_doc(&key, &raw, format.as_format_ref(), &identity_column)?;
            return Ok(Some(SpatialRow::stored(doc_id.to_string(), doc)));
        }
        let Some(pk) = columnar_spatial_doc_pk(doc_id) else {
            return Ok(None);
        };
        let key = (
            nodedb_types::DatabaseId::new(database_id),
            crate::types::TenantId::new(tid),
            collection.to_string(),
        );
        let (Some(engine), Some(row)) = (
            self.columnar_engines.get(&key),
            self.read_columnar_row_at(&key, &pk, at)?,
        ) else {
            return Ok(None);
        };
        SpatialRow::columnar(engine.schema(), row).map(Some)
    }
}

#[cfg(test)]
#[path = "cut_rows_tests.rs"]
mod tests;
