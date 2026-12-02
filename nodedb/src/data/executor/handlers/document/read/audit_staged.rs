// SPDX-License-Identifier: BUSL-1.1

//! The reading transaction's staged document puts as audit-log versions.
//!
//! An `AS OF SYSTEM TIME NULL` read inside a transaction returns every
//! committed version, then one version per row the transaction staged. A
//! staged version shows the interval the transaction gave the row, and the
//! ordinal one above the clock's last as its system time.
//!
//! A staged delete closes the row in the read: it adds a delete version
//! after the committed one, as a committed delete does. The committed
//! version stays in the read unchanged, and stays the system-current
//! version in storage until COMMIT writes the delete. The session stamps
//! the transaction's id on every read inside a block, so the read finds its
//! overlay.

use nodedb_physical::physical_plan::ValidTimeBounds;
use nodedb_types::{StorageKey, Surrogate};

use super::audit_body::inject_temporal_columns;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::transaction::overlay::{Staged, StagedValidity};
use crate::types::{DatabaseId, TenantId, TxnId};

/// One audit-log read's view of its transaction's staged rows.
pub(super) struct StagedAuditRead<'a> {
    pub txn_id: TxnId,
    pub coll_key: &'a (DatabaseId, TenantId, String),
    /// The valid-time instant the read selects, `None` for every version.
    pub valid_at_ms: Option<i64>,
    /// The scan predicate, judged on the stored body.
    pub matches: &'a dyn Fn(&StorageKey, &[u8]) -> bool,
    /// The stored body as an audit-log body without temporal columns.
    pub render: &'a dyn Fn(&[u8]) -> crate::Result<Vec<u8>>,
}

impl CoreLoop {
    /// Append a version to `rows` for each put and delete `read`'s
    /// transaction staged in the collection. No-op when it stages nothing.
    pub(super) fn append_staged_audit_versions(
        &self,
        read: StagedAuditRead<'_>,
        rows: &mut Vec<(StorageKey, Vec<u8>)>,
    ) -> crate::Result<()> {
        // Read-your-own-writes refreshes the lease (see the reaper).
        self.touch_overlay(read.txn_id);
        let Some(overlay) = self.txn_overlays.get(&read.txn_id) else {
            return Ok(());
        };
        let (database_id, tenant, collection) = read.coll_key;
        // One above the clock's last ordinal, read without advancing it.
        // Every committed version sits at or below the last ordinal.
        let system_from = self.hlc.peek().saturating_add(1);
        for item in overlay.iter_for_collection(read.coll_key) {
            let (surrogate, staged) = item?;
            let key = StorageKey::for_surrogate(Surrogate::new(surrogate));
            let body = match staged.as_ref() {
                Staged::Put(body) => body,
                Staged::Tombstone => {
                    // A delete version holds the cells of the committed
                    // version it closes, under an empty interval. A
                    // valid-time instant never falls in it.
                    if read.valid_at_ms.is_some() {
                        continue;
                    }
                    let Some(closed) = self.sparse.versioned_get_stamped(
                        database_id.as_u64(),
                        tenant.as_u64(),
                        collection,
                        &key,
                        None,
                    )?
                    else {
                        continue;
                    };
                    if !(read.matches)(&key, closed.body.as_slice()) {
                        continue;
                    }
                    let rendered = (read.render)(closed.body.as_slice())?;
                    let with_ts =
                        inject_temporal_columns(&rendered, system_from, i64::MIN, i64::MIN)?;
                    rows.push((key, with_ts));
                    continue;
                }
            };
            let valid = match overlay.staged_validity(read.coll_key, surrogate)? {
                StagedValidity::Interval(valid) => valid,
                StagedValidity::Deleted => ValidTimeBounds::ALL_TIME,
                StagedValidity::Unstaged => self
                    .sparse
                    .versioned_current_validity(
                        database_id.as_u64(),
                        tenant.as_u64(),
                        collection,
                        &key,
                    )?
                    .map_or(ValidTimeBounds::ALL_TIME, ValidTimeBounds::from),
            };
            if read.valid_at_ms.is_some_and(|at_ms| !valid.holds(at_ms)) {
                continue;
            }
            if !(read.matches)(&key, body.as_slice()) {
                continue;
            }
            let rendered = (read.render)(body.as_slice())?;
            let with_ts =
                inject_temporal_columns(&rendered, system_from, valid.from_ms, valid.until_ms)?;
            rows.push((key, with_ts));
        }
        Ok(())
    }
}
