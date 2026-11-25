// SPDX-License-Identifier: BUSL-1.1

//! The row read of a native range scan. Each base row is resolved against the
//! transaction overlay before the range and RLS predicate sees it. The read
//! stops at `keep` kept rows.
//!
//! The scan byte budget bounds the bytes of the kept rows, checked as each
//! row is kept. A kept total over the budget is `ResourcesExhausted`, so the
//! read returns every kept row or fails. No row count derived from the
//! budget ever cuts the read short.
//!
//! An early stop stays correct with a transaction overlay. A staged delete or
//! a staged put that fails the predicate never counts toward `keep`. A read
//! that stops early already holds `keep` rows of the answer, so it skips the
//! staged additions. A read that does not stop early visited every base row,
//! so it runs the additions after the walk.

use nodedb_types::StorageKey;

use crate::bridge::envelope::ErrorCode;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::scan_budget;
use crate::data::executor::handlers::transaction::overlay::{DocBaseRow, DocOverlayView};
use crate::engine::sparse::btree_versioned::VersionedScanParams;
use crate::types::{DatabaseId, TenantId, TxnId};

/// The range and RLS test a range scan runs on one stored or staged body.
pub(super) type RangeMatch<'m> = dyn Fn(&StorageKey, &[u8]) -> crate::Result<bool> + 'm;

/// Inputs of [`CoreLoop::range_scan_read`].
pub(super) struct RangeScanRead<'a> {
    pub config_key: &'a (DatabaseId, TenantId, String),
    /// The rows a secondary index names, in storage-key order. `None` reads
    /// the current version of every row.
    pub candidates: Option<Vec<StorageKey>>,
    /// The number of kept rows the read stops at. `usize::MAX` keeps every
    /// matching row.
    pub keep: usize,
    /// `QueryTuning::max_scan_result_bytes`. `0` disables the bound.
    pub budget_bytes: usize,
    /// The transaction whose staged writes the read folds in.
    pub overlay_txn: Option<TxnId>,
}

/// The predicate, the row bound and the byte bound every offered row passes.
struct RangeRowSink<'a, 'm> {
    matches: &'a RangeMatch<'m>,
    keep: usize,
    budget_bytes: usize,
    kept_bytes: usize,
    rows: Vec<(StorageKey, Vec<u8>)>,
}

impl RangeRowSink<'_, '_> {
    /// Keep row `key` with stored or staged `body` when it passes the
    /// predicate. Returns whether the row is kept.
    fn offer(&mut self, key: &StorageKey, body: &[u8]) -> crate::Result<bool> {
        if !(self.matches)(key, body)? {
            return Ok(false);
        }
        self.kept_bytes = self
            .kept_bytes
            .saturating_add(body.len())
            .saturating_add(scan_budget::KEY_BYTES);
        if scan_budget::budget_exceeded(self.kept_bytes, self.budget_bytes) {
            return Err(crate::Error::DataPlane(ErrorCode::ResourcesExhausted));
        }
        self.rows.push((*key, body.to_vec()));
        Ok(true)
    }

    /// Resolve base row `key` against `view`, then offer what the
    /// transaction sees in its place.
    fn offer_base(
        &mut self,
        view: Option<&mut DocOverlayView<'_>>,
        key: &StorageKey,
        body: &[u8],
    ) -> crate::Result<bool> {
        let Some(view) = view else {
            return self.offer(key, body);
        };
        match view.resolve_base(key)? {
            DocBaseRow::Hidden => Ok(false),
            DocBaseRow::Base => self.offer(key, body),
            DocBaseRow::Staged(staged) => self.offer(key, &staged),
        }
    }

    fn full(&self) -> bool {
        self.rows.len() >= self.keep
    }
}

impl CoreLoop {
    /// Read the rows of a range scan: the current base rows, merged with the
    /// staged writes of `read.overlay_txn`, that pass `matches`, up to
    /// `read.keep` kept rows.
    ///
    /// `stop` ends the read where it stands. The caller checks the signal it
    /// owns and fails a read it cut short.
    pub(super) fn range_scan_read(
        &self,
        read: RangeScanRead<'_>,
        matches: &RangeMatch<'_>,
        stop: &dyn Fn() -> bool,
    ) -> crate::Result<Vec<(StorageKey, Vec<u8>)>> {
        let RangeScanRead {
            config_key,
            candidates,
            keep,
            budget_bytes,
            overlay_txn,
        } = read;
        let database_id = config_key.0.as_u64();
        let tid = config_key.1.as_u64();
        let collection = config_key.2.as_str();
        let mut sink = RangeRowSink {
            matches,
            keep,
            budget_bytes,
            kept_bytes: 0,
            rows: Vec::new(),
        };
        // A range scan always reads the current version, so the overlay
        // selects no valid-time instant.
        let mut view: Option<DocOverlayView<'_>> =
            overlay_txn.and_then(|txn_id| self.doc_overlay_view(txn_id, config_key, None));

        match candidates {
            Some(keys) => {
                for key in keys {
                    if sink.full() || stop() {
                        break;
                    }
                    // An index entry with no current body names no base row.
                    // A staged put of that row is an addition below.
                    if let Some(body) = self.sparse.get(database_id, tid, collection, &key)? {
                        sink.offer_base(view.as_mut(), &key, &body)?;
                    }
                }
            }
            None => self.sparse.versioned_visit_as_of(
                VersionedScanParams {
                    database_id,
                    tenant: tid,
                    coll: collection,
                    sys_cutoff: None,
                    valid_at_ms: None,
                    limit: keep,
                },
                None,
                stop,
                |key, body| sink.offer_base(view.as_mut(), key, body),
            )?,
        }

        // Staged puts for rows the base read never visited. A full sink
        // already holds the answer. A read `stop` ended is failed by its
        // caller, so it skips them too.
        if let Some(view) = view
            && !sink.full()
            && !stop()
        {
            view.for_each_addition(|key, staged| -> crate::Result<bool> {
                sink.offer(&key, staged)?;
                Ok(!sink.full())
            })?;
        }
        Ok(sink.rows)
    }
}
