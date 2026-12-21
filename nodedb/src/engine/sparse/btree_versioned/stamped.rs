// SPDX-License-Identifier: BUSL-1.1

//! Reads that hand back each visible version with its stamps.
//!
//! A clone copies a source row as the same logical version: the copy keeps
//! the source version's system-time ordinal and valid interval. These reads
//! give the copy both, beside the body.

use std::ops::ControlFlow;

use nodedb_types::StorageKey;
use redb::ReadableDatabase;

use super::doc::DOCUMENTS_VERSIONED;
use super::key::{coll_prefix, coll_prefix_end};
use super::value::decode_value;
use super::visible::{RowRef, ScanRange, for_each_visible, visible_version};
use crate::engine::sparse::btree::{SparseEngine, redb_err};
use crate::engine::sparse::scan_stop::never_stop;

/// One live version with the stamps it was written at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StampedVersion {
    pub doc_id: StorageKey,
    /// The version's system-time ordinal.
    pub sys_from: i64,
    pub valid_from_ms: i64,
    pub valid_until_ms: i64,
    pub body: Vec<u8>,
}

/// Where one stamped page reads.
pub struct StampedScan<'a> {
    pub database_id: u64,
    pub tenant: u64,
    pub coll: &'a str,
    /// System-time ordinal cutoff (`None` = current).
    pub sys_cutoff: Option<i64>,
    /// Rows the page holds at most.
    pub limit: usize,
}

impl SparseEngine {
    /// The rows after `after` in doc-id order, each as its version visible
    /// at `scan.sys_cutoff`. A row whose visible version is a tombstone or
    /// an erasure is absent.
    pub fn versioned_scan_stamped_after(
        &self,
        scan: StampedScan<'_>,
        after: Option<&StorageKey>,
    ) -> crate::Result<Vec<StampedVersion>> {
        let StampedScan {
            database_id,
            tenant,
            coll,
            sys_cutoff,
            limit,
        } = scan;
        let mut out = Vec::new();
        if limit == 0 {
            return Ok(out);
        }
        let lo = coll_prefix(database_id, tenant, coll);
        let hi = coll_prefix_end(database_id, tenant, coll);
        // Every version key of `after` is `{lo}{after}\x00{sys_from}`, so
        // `\x01` after the id is the first key past all of them.
        let start = match after {
            Some(after) => format!("{lo}{after}\x01"),
            None => lo.clone(),
        };
        let txn = self.db.begin_read().map_err(|e| redb_err("read txn", e))?;
        let t = txn
            .open_table(DOCUMENTS_VERSIONED)
            .map_err(|e| redb_err("open table", e))?;
        for_each_visible(
            &t,
            ScanRange {
                coll,
                prefix: &lo,
                start: &start,
                end: &hi,
            },
            sys_cutoff,
            &never_stop,
            |row| {
                out.push(StampedVersion {
                    doc_id: row.doc_id,
                    sys_from: row.sys_from,
                    valid_from_ms: row.value.valid_from_ms,
                    valid_until_ms: row.value.valid_until_ms,
                    body: row.value.body.to_vec(),
                });
                Ok(if out.len() >= limit {
                    ControlFlow::Break(())
                } else {
                    ControlFlow::Continue(())
                })
            },
        )?;
        Ok(out)
    }

    /// The version of `doc_id` visible at `sys_cutoff` (`None` = current),
    /// with its stamps. `None` when no version is visible or the visible one
    /// is a tombstone or an erasure.
    pub fn versioned_get_stamped(
        &self,
        database_id: u64,
        tenant: u64,
        coll: &str,
        doc_id: &StorageKey,
        sys_cutoff: Option<i64>,
    ) -> crate::Result<Option<StampedVersion>> {
        let txn = self.db.begin_read().map_err(|e| redb_err("read txn", e))?;
        let t = txn
            .open_table(DOCUMENTS_VERSIONED)
            .map_err(|e| redb_err("open table", e))?;
        let row = RowRef {
            database_id,
            tenant,
            coll,
            doc_id,
        };
        let Some((sys_from, guard)) = visible_version(&t, row, sys_cutoff)? else {
            return Ok(None);
        };
        let decoded = decode_value(guard.value())?;
        if !decoded.is_live() {
            return Ok(None);
        }
        Ok(Some(StampedVersion {
            doc_id: *doc_id,
            sys_from,
            valid_from_ms: decoded.valid_from_ms,
            valid_until_ms: decoded.valid_until_ms,
            body: decoded.body.to_vec(),
        }))
    }

    /// The valid interval `(valid_from_ms, valid_until_ms)` of the current
    /// version of `doc_id`, read inside `txn` so it sees the versions `txn`
    /// staged. `None` when the row has no live current version.
    pub fn versioned_current_validity_in_txn(
        &self,
        txn: &redb::WriteTransaction,
        database_id: u64,
        tenant: u64,
        coll: &str,
        doc_id: &StorageKey,
    ) -> crate::Result<Option<(i64, i64)>> {
        let row = RowRef {
            database_id,
            tenant,
            coll,
            doc_id,
        };
        validity_in_txn(txn, row, None)
    }

    /// The valid interval of the newest version of `doc_id` stored strictly
    /// below the system-time ordinal `sys_from`, read inside `txn`. A
    /// version at `sys_from` itself is not read, so a write that re-stamps
    /// `sys_from` resolves against the same predecessor every time. `None`
    /// when no live version sits below `sys_from`.
    pub fn versioned_validity_below_in_txn(
        &self,
        txn: &redb::WriteTransaction,
        database_id: u64,
        tenant: u64,
        coll: &str,
        doc_id: &StorageKey,
        sys_from: i64,
    ) -> crate::Result<Option<(i64, i64)>> {
        let Some(cutoff) = sys_from.checked_sub(1) else {
            return Ok(None);
        };
        let row = RowRef {
            database_id,
            tenant,
            coll,
            doc_id,
        };
        validity_in_txn(txn, row, Some(cutoff))
    }

    /// [`Self::versioned_current_validity_in_txn`] read outside any write
    /// transaction.
    pub fn versioned_current_validity(
        &self,
        database_id: u64,
        tenant: u64,
        coll: &str,
        doc_id: &StorageKey,
    ) -> crate::Result<Option<(i64, i64)>> {
        Ok(self
            .versioned_get_stamped(database_id, tenant, coll, doc_id, None)?
            .map(|version| (version.valid_from_ms, version.valid_until_ms)))
    }
}

/// The valid interval of `row`'s version visible at `cutoff` (`None` =
/// current), read inside `txn`. `None` when that version is not live.
fn validity_in_txn(
    txn: &redb::WriteTransaction,
    row: RowRef<'_>,
    cutoff: Option<i64>,
) -> crate::Result<Option<(i64, i64)>> {
    let t = txn
        .open_table(DOCUMENTS_VERSIONED)
        .map_err(|e| redb_err("open table", e))?;
    let Some((_, guard)) = visible_version(&t, row, cutoff)? else {
        return Ok(None);
    };
    let decoded = decode_value(guard.value())?;
    Ok(decoded
        .is_live()
        .then_some((decoded.valid_from_ms, decoded.valid_until_ms)))
}

#[cfg(test)]
#[path = "stamped_tests.rs"]
mod tests;
