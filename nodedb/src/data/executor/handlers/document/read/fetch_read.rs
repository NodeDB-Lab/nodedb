// SPDX-License-Identifier: BUSL-1.1

//! The row read of a current or cut document scan. Each base row is resolved
//! against the transaction overlay, filtered and shaped while the store reads
//! it. The read stops at `keep` kept rows.
//!
//! The memory budget bounds the bytes of the kept rows, not of the rows read.
//! It applies only to a read with no row bound, `keep == usize::MAX`. A read
//! with a row bound holds at most `keep` rows.
//!
//! An early stop stays correct with a transaction overlay. Each base row is
//! resolved against the overlay before the filter sees it, so a staged delete
//! or a staged put that fails the filter never counts toward `keep`. A read
//! that stops early already holds `keep` rows of the answer, so it skips the
//! staged additions. A read that does not stop early visited every base row,
//! so its seen set is complete, and it runs the additions after the walk.

use nodedb_crs::CrsContext;
use nodedb_types::{StorageKey, SurrogateBitmap};

use super::fetch::{KEY_BYTES, StoredBody};
use crate::bridge::envelope::ErrorCode;
use crate::bridge::scan_filter::ScanFilter;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::scan_budget;
use crate::data::executor::handlers::transaction::overlay::{
    DocBaseRow, DocOverlayView, SidecarRowShape, staged_vector_scan_body, staged_vector_sidecar,
};
use crate::data::executor::handlers::vector_row_column::with_vector_column;
use crate::data::executor::row_shape::sparse_row_to_native_doc;
use crate::data::executor::scan_normalize::sparse_row_to_doc;
use crate::data::executor::sparse_body_format::SparseBodyFormatRef;
use crate::engine::sparse::btree_versioned::VersionedScanParams;
use crate::types::{DatabaseId, TenantId, TxnId};

/// Inputs of [`CoreLoop::document_scan_read`].
pub(super) struct DocScanRead<'a> {
    pub database_id: u64,
    pub tid: u64,
    pub collection: &'a str,
    /// System-time ordinal cutoff. `None` reads the current version.
    pub sys_cutoff: Option<i64>,
    /// The valid-time instant the read selects. `None` selects no instant.
    pub valid_at_ms: Option<i64>,
    /// The number of kept rows the read stops at. `usize::MAX` keeps every
    /// matching row.
    pub keep: usize,
    pub filters: &'a [ScanFilter],
    /// The surrogates a cross-engine prefilter admits. `None` admits all.
    pub prefilter: Option<&'a SurrogateBitmap>,
    pub stored: StoredBody<'a>,
    /// Normalize each document row to MessagePack. A cut read hands its rows
    /// downstream with no schema, so it sets this.
    pub native: bool,
    /// The transaction whose staged writes the read folds in.
    pub overlay_txn: Option<TxnId>,
    /// `QueryTuning::max_scan_result_bytes`. `0` disables the bound.
    pub budget_bytes: usize,
}

/// Turns a stored or staged body into the row the downstream stages read.
struct RowShaper<'a> {
    core: &'a CoreLoop,
    database_id: u64,
    tid: u64,
    collection: &'a str,
    stored: StoredBody<'a>,
    native: bool,
    identity_column: &'a str,
    /// The vector-primary field a sidecar row carries its vector under.
    vector_field: Option<&'a str>,
    /// The system-time ordinal a sidecar row reads its vector at.
    at: Option<i64>,
}

impl RowShaper<'_> {
    /// The downstream row of the stored `body` of `key`.
    fn stored_row(&self, key: &StorageKey, body: &[u8]) -> crate::Result<Vec<u8>> {
        match self.stored {
            StoredBody::VectorSidecar => {
                let (_, values) = sparse_row_to_doc(
                    key,
                    body,
                    SparseBodyFormatRef::VectorSidecar,
                    self.identity_column,
                )?;
                // The row reads with the vector its node carries at the cut.
                let Some(field) = self.vector_field else {
                    return Ok(values);
                };
                let vector = self.core.primary_vector_at(
                    self.database_id,
                    self.tid,
                    self.collection,
                    field,
                    key.surrogate(),
                    self.at,
                )?;
                with_vector_column(&values, field, &vector)
            }
            StoredBody::Document(schema) if self.native => {
                let (_, native) = sparse_row_to_native_doc(
                    key,
                    body,
                    SparseBodyFormatRef::from_schema(schema),
                    self.identity_column,
                )?;
                Ok(native)
            }
            StoredBody::Document(_) => Ok(body.to_vec()),
        }
    }
}

/// The prefilter, the filter and the bound every row offered to the read
/// passes through.
struct RowSink<'a> {
    filters: &'a [ScanFilter],
    prefilter: Option<&'a SurrogateBitmap>,
    crs: &'a CrsContext<'static>,
    keep: usize,
    /// The kept-byte bound. `0` means none.
    budget_bytes: usize,
    kept_bytes: usize,
    rows: Vec<(StorageKey, Vec<u8>)>,
}

impl RowSink<'_> {
    /// Keep the row `key` when it passes the prefilter and the filter.
    /// `stored` is the row in its stored encoding, which the filter reads.
    /// `shape` builds the kept row. Returns whether the row is kept.
    fn offer(
        &mut self,
        shaper: &RowShaper<'_>,
        key: &StorageKey,
        stored: &[u8],
        shape: impl FnOnce() -> crate::Result<Vec<u8>>,
    ) -> crate::Result<bool> {
        if self
            .prefilter
            .is_some_and(|pf| !pf.contains(key.surrogate()))
        {
            return Ok(false);
        }
        if !shaper
            .stored
            .matches(self.filters, key, stored, shaper.identity_column, self.crs)?
        {
            return Ok(false);
        }
        let row = shape()?;
        self.kept_bytes = self
            .kept_bytes
            .saturating_add(row.len())
            .saturating_add(KEY_BYTES);
        if scan_budget::budget_exceeded(self.kept_bytes, self.budget_bytes) {
            return Err(crate::Error::DataPlane(ErrorCode::ResourcesExhausted));
        }
        self.rows.push((*key, row));
        Ok(true)
    }

    /// Offer the base row `key` with its stored `body`.
    fn offer_base(
        &mut self,
        shaper: &RowShaper<'_>,
        key: &StorageKey,
        body: &[u8],
    ) -> crate::Result<bool> {
        self.offer(shaper, key, body, || shaper.stored_row(key, body))
    }

    /// Offer the staged put of `key`, whose overlay bytes are `staged`.
    fn offer_staged(
        &mut self,
        shaper: &RowShaper<'_>,
        key: &StorageKey,
        staged: &[u8],
    ) -> crate::Result<bool> {
        match shaper.stored {
            // A staged vector-primary row holds its sidecar and its vector.
            // The filter reads the sidecar as it reads a stored one, and the
            // kept row carries the staged vector.
            StoredBody::VectorSidecar => {
                let sidecar = staged_vector_sidecar(staged)?;
                self.offer(shaper, key, &sidecar, || {
                    staged_vector_scan_body(
                        SidecarRowShape::Normalized,
                        key,
                        staged,
                        shaper.identity_column,
                        shaper.vector_field,
                    )
                })
            }
            // A staged document body is encoded as a stored body is.
            StoredBody::Document(_) => self.offer_base(shaper, key, staged),
        }
    }

    fn full(&self) -> bool {
        self.rows.len() >= self.keep
    }
}

impl CoreLoop {
    /// Read the rows of a current or cut document scan: base rows at
    /// `read.sys_cutoff`, merged with the staged writes of
    /// `read.overlay_txn`, filtered by `read.prefilter` and `read.filters`,
    /// up to `read.keep` kept rows.
    ///
    /// A kept-row total over the budget on a read with no row bound is
    /// `ResourcesExhausted`, raised the moment the total passes it. `stop`
    /// ends the read where it stands. The caller checks the signal it owns.
    pub(super) fn document_scan_read(
        &self,
        read: DocScanRead<'_>,
        stop: &dyn Fn() -> bool,
    ) -> crate::Result<Vec<(StorageKey, Vec<u8>)>> {
        let DocScanRead {
            database_id,
            tid,
            collection,
            sys_cutoff,
            valid_at_ms,
            keep,
            filters,
            prefilter,
            stored,
            native,
            overlay_txn,
            budget_bytes,
        } = read;
        let crs = self.crs_context();
        let identity_column = self.identity_column(database_id, tid, collection);
        let vector_field = match stored {
            StoredBody::VectorSidecar => self.vector_primary_field(database_id, tid, collection),
            StoredBody::Document(_) => None,
        };
        let shaper = RowShaper {
            core: self,
            database_id,
            tid,
            collection,
            stored,
            native,
            identity_column: &identity_column,
            vector_field: vector_field.as_deref(),
            at: sys_cutoff,
        };
        let mut sink = RowSink {
            filters,
            prefilter,
            crs: &crs,
            keep,
            budget_bytes: if keep == usize::MAX { budget_bytes } else { 0 },
            kept_bytes: 0,
            rows: Vec::new(),
        };
        let coll_key = (
            DatabaseId::new(database_id),
            TenantId::new(tid),
            collection.to_string(),
        );
        let mut view: Option<DocOverlayView<'_>> =
            overlay_txn.and_then(|txn_id| self.doc_overlay_view(txn_id, &coll_key, valid_at_ms));

        self.sparse.versioned_visit_as_of(
            VersionedScanParams {
                database_id,
                tenant: tid,
                coll: collection,
                sys_cutoff,
                valid_at_ms,
                limit: keep,
            },
            None,
            stop,
            |key, body| {
                let Some(view) = view.as_mut() else {
                    return sink.offer_base(&shaper, key, body);
                };
                match view.resolve_base(key)? {
                    DocBaseRow::Hidden => Ok(false),
                    DocBaseRow::Base => sink.offer_base(&shaper, key, body),
                    DocBaseRow::Staged(staged) => sink.offer_staged(&shaper, key, &staged),
                }
            },
        )?;

        // Staged puts for rows the base read never visited. A full sink
        // already holds the answer, and its seen set is partial. A read the
        // deadline stopped is failed by its caller, so it skips them too.
        if let Some(view) = view
            && !sink.full()
            && !stop()
        {
            view.for_each_addition(|key, staged| -> crate::Result<bool> {
                sink.offer_staged(&shaper, &key, staged)?;
                Ok(!sink.full())
            })?;
        }
        Ok(sink.rows)
    }
}
