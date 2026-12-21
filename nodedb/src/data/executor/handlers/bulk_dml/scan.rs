// SPDX-License-Identifier: BUSL-1.1

//! The rows a predicate write matches, and the OLLP helpers that compare
//! them with a carried prediction.
//!
//! Every document collection holds its rows in the versioned table, and the
//! reads here take each row's current version there.

use std::ops::ControlFlow;

use crate::bridge::scan_filter::ScanFilter;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::filter_match::HeldEvalError;
use nodedb_types::StorageKey;

/// One matched row: its storage key and its current stored body.
pub(in crate::data::executor) type MatchedRow = (StorageKey, Vec<u8>);

impl CoreLoop {
    /// Each `(row key, current body)` in `collection` that `filters` match.
    ///
    /// Autocommit bulk delete, update and TRUNCATE, facet counts and the
    /// Calvin resolve read their matched set here. A transaction reads it through
    /// [`Self::current_rows_where`] with its overlay folded in. A filter
    /// evaluation error fails the read.
    pub(in crate::data::executor) fn current_matching_rows(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        filters: &[ScanFilter],
    ) -> crate::Result<Vec<MatchedRow>> {
        self.matching_rows_at(database_id, tid, collection, filters, None)
    }

    /// [`Self::current_matching_rows`] read at `system_as_of`: `None` reads
    /// each row's current version, `Some(ordinal)` the version visible at
    /// `ordinal`. Folds no transaction overlay.
    pub(in crate::data::executor) fn matching_rows_at(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        filters: &[ScanFilter],
        system_as_of: Option<i64>,
    ) -> crate::Result<Vec<MatchedRow>> {
        self.matching_rows_with_rls_at(database_id, tid, collection, &[], filters, system_as_of)
    }

    /// Variant of [`Self::matching_rows_at`] evaluating `rls` fail-closed before
    /// user `filters`.
    pub(in crate::data::executor) fn matching_rows_with_rls_at(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        rls: &[ScanFilter],
        filters: &[ScanFilter],
        system_as_of: Option<i64>,
    ) -> crate::Result<Vec<MatchedRow>> {
        let crs = self.crs_context();
        let raw_matches =
            self.strict_aware_rls_where_matcher(database_id, tid, collection, rls, filters, &crs);
        let held = HeldEvalError::default();
        let matches = |row_key: &StorageKey, body: &[u8]| held.check(|| raw_matches(row_key, body));
        let rows = self.rows_where_at(database_id, tid, collection, system_as_of, &matches)?;
        held.finish(rows)
    }

    /// The storage key of each row of `collection` at its current version.
    pub(in crate::data::executor) fn current_row_keys(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
    ) -> crate::Result<Vec<StorageKey>> {
        let mut keys = Vec::new();
        self.for_each_current_row(database_id, tid, collection, |key, _| {
            keys.push(*key);
            Ok(ControlFlow::Continue(()))
        })?;
        Ok(keys)
    }

    /// Each `(row key, current body)` in `collection` that `matches` accepts.
    /// A row whose current version is a tombstone is absent.
    pub(in crate::data::executor) fn current_rows_where(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        matches: &dyn Fn(&StorageKey, &[u8]) -> bool,
    ) -> crate::Result<Vec<MatchedRow>> {
        let mut rows = Vec::new();
        self.sparse.scan_documents_for_each(
            database_id,
            tid,
            collection,
            usize::MAX,
            |key, body| {
                if matches(key, body) {
                    rows.push((*key, body.to_vec()));
                }
                Ok(())
            },
        )?;
        Ok(rows)
    }

    /// Each `(row key, body)` in `collection` that `matches` accepts, read
    /// at `system_as_of`: `None` reads each row's current version
    /// ([`Self::current_rows_where`]), `Some(ordinal)` the version visible
    /// at `ordinal`. A row whose visible version is a tombstone is absent.
    pub(in crate::data::executor) fn rows_where_at(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        system_as_of: Option<i64>,
        matches: &dyn Fn(&StorageKey, &[u8]) -> bool,
    ) -> crate::Result<Vec<MatchedRow>> {
        let Some(ordinal) = system_as_of else {
            return self.current_rows_where(database_id, tid, collection, matches);
        };
        self.sparse.versioned_scan_as_of(
            crate::engine::sparse::btree_versioned::VersionedScanParams {
                database_id,
                tenant: tid,
                coll: collection,
                sys_cutoff: Some(ordinal),
                valid_at_ms: None,
                limit: usize::MAX,
            },
            matches,
            &crate::engine::sparse::scan_stop::never_stop,
        )
    }

    /// The first `limit` rows of `collection` in key order, each at its
    /// current version, with no filter.
    pub(in crate::data::executor) fn current_rows(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        limit: usize,
    ) -> crate::Result<Vec<MatchedRow>> {
        self.sparse
            .scan_documents(database_id, tid, collection, limit)
    }

    /// Visit each row of `collection` at its current version, in key order,
    /// one row in memory at a time, until `visit` breaks. A visit error ends
    /// the scan and is returned.
    pub(in crate::data::executor) fn for_each_current_row(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        visit: impl FnMut(&StorageKey, &[u8]) -> crate::Result<ControlFlow<()>>,
    ) -> crate::Result<()> {
        self.sparse
            .scan_documents_while(database_id, tid, collection, visit)
    }

    /// The current stored body of one row, `None` when the row is absent.
    ///
    /// This is the per-row form of the view [`Self::current_rows_where`]
    /// scans. A predicate write reads each matched row's pre-image here.
    pub(in crate::data::executor) fn current_row_body(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        key: &StorageKey,
    ) -> crate::Result<Option<Vec<u8>>> {
        self.sparse.get(database_id, tid, collection, key)
    }

    /// [`Self::current_row_body`] read inside `txn`, so it sees the writes
    /// `txn` staged.
    pub(in crate::data::executor) fn current_row_body_in_txn(
        &self,
        txn: &redb::WriteTransaction,
        database_id: u64,
        tid: u64,
        collection: &str,
        key: &StorageKey,
    ) -> crate::Result<Option<Vec<u8>>> {
        self.sparse
            .get_in_txn(txn, database_id, tid, collection, key)
    }
}

/// Convert the carried OLLP predicted surrogate set into the sorted list of
/// storage keys to apply the bulk mutation to.
///
/// This is the determinism anchor for multi-replica OLLP: every replica —
/// leader and follower — mutates EXACTLY this set, derived from the leader's
/// verified prediction carried in the plan, rather than from a per-replica
/// local scan (which can differ when a follower's redb snapshot lags). Output
/// is sorted ascending by surrogate so the apply order is identical on every
/// replica.
pub(in crate::data::executor) fn ollp_predicted_doc_ids(predicted: &[u32]) -> Vec<StorageKey> {
    let mut surrogates: Vec<u32> = predicted.to_vec();
    surrogates.sort_unstable();
    surrogates
        .into_iter()
        .map(|s| StorageKey::for_surrogate(nodedb_types::Surrogate::new(s)))
        .collect()
}

/// Compute the sorted list of surrogates from scanned storage keys.
///
/// Feeds the OLLP verification comparison on both sides: Data Plane and
/// Control Plane pre-exec.
pub(in crate::data::executor) fn ollp_actual_surrogates(doc_ids: &[StorageKey]) -> Vec<u32> {
    let mut surrogates: Vec<u32> = doc_ids.iter().map(|k| k.surrogate().as_u32()).collect();
    surrogates.sort_unstable();
    surrogates
}

/// True when the live `matching_ids` surrogate set equals the carried
/// `predicted` set. Both sides are sorted before comparison, so the result is
/// deterministic on every replica. Shared by the bulk-DML apply handlers and
/// the transaction prediction check (`TxnPrediction::holds`) so the
/// `actual == predicted` guard lives in exactly one place.
pub(in crate::data::executor) fn ollp_surrogates_match(
    matching_ids: &[StorageKey],
    predicted: &[u32],
) -> bool {
    let actual = ollp_actual_surrogates(matching_ids);
    let mut predicted_sorted: Vec<u32> = predicted.to_vec();
    predicted_sorted.sort_unstable();
    actual == predicted_sorted
}

/// True when the recomputed `actual` implicit-edge set equals the carried
/// `predicted` edge set. Both sides are sorted via `OllpPredictedEdge`'s
/// derived `Ord`, matching the surrogate-set comparison's determinism contract.
pub(in crate::data::executor) fn ollp_edges_match(
    mut actual: Vec<nodedb_physical::physical_plan::OllpPredictedEdge>,
    predicted: &[nodedb_physical::physical_plan::OllpPredictedEdge],
) -> bool {
    actual.sort_unstable();
    let mut predicted_sorted = predicted.to_vec();
    predicted_sorted.sort_unstable();
    actual == predicted_sorted
}

#[cfg(test)]
#[path = "scan_tests.rs"]
mod tests;
