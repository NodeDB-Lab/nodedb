// SPDX-License-Identifier: BUSL-1.1

//! The valid interval a document write gives the version it stores.
//!
//! A write carries a [`ValidTimeChange`]. An insert replaces both bounds.
//! An update keeps each bound it does not name from the row's current
//! version. A row with no current version is valid for all time.

use nodedb_physical::physical_plan::{ValidTimeBounds, ValidTimeChange};

use crate::data::executor::core_loop::CoreLoop;
use crate::engine::document::store::StorageKey;

/// One row a valid-time change applies to.
#[derive(Clone, Copy)]
pub(in crate::data::executor) struct ValidTimeRow<'a> {
    pub database_id: u64,
    pub tid: u64,
    pub collection: &'a str,
    pub key: &'a StorageKey,
}

impl CoreLoop {
    /// The interval the new version of `row` takes under `change`, read
    /// inside `txn` so a version `txn` staged is the one it replaces.
    ///
    /// A change that names both bounds reads nothing. So does a write to a
    /// collection that is not bitemporal: its versions are valid for all
    /// time.
    pub(in crate::data::executor) fn resolve_valid_time_in_txn(
        &self,
        txn: &redb::WriteTransaction,
        row: ValidTimeRow<'_>,
        bitemporal: bool,
        change: ValidTimeChange,
    ) -> crate::Result<ValidTimeBounds> {
        let prior = if names_both(&change) || !bitemporal {
            ValidTimeBounds::ALL_TIME
        } else {
            self.sparse
                .versioned_current_validity_in_txn(
                    txn,
                    row.database_id,
                    row.tid,
                    row.collection,
                    row.key,
                )?
                .map_or(ValidTimeBounds::ALL_TIME, ValidTimeBounds::from)
        };
        Ok(change.apply_to(prior)?)
    }

    /// [`Self::resolve_valid_time_in_txn`] for a version stamped at the
    /// system-time ordinal `sys_from`. The prior interval is the newest
    /// version strictly below `sys_from`, so every apply of one record
    /// resolves the same interval, whether or not its own version exists.
    pub(in crate::data::executor) fn resolve_valid_time_below_in_txn(
        &self,
        txn: &redb::WriteTransaction,
        row: ValidTimeRow<'_>,
        bitemporal: bool,
        change: ValidTimeChange,
        sys_from: i64,
    ) -> crate::Result<ValidTimeBounds> {
        let prior = if names_both(&change) || !bitemporal {
            ValidTimeBounds::ALL_TIME
        } else {
            self.sparse
                .versioned_validity_below_in_txn(
                    txn,
                    row.database_id,
                    row.tid,
                    row.collection,
                    row.key,
                    sys_from,
                )?
                .map_or(ValidTimeBounds::ALL_TIME, ValidTimeBounds::from)
        };
        Ok(change.apply_to(prior)?)
    }

    /// [`Self::resolve_valid_time_in_txn`] read outside any write
    /// transaction.
    pub(in crate::data::executor) fn resolve_valid_time(
        &self,
        row: ValidTimeRow<'_>,
        bitemporal: bool,
        change: ValidTimeChange,
    ) -> crate::Result<ValidTimeBounds> {
        let prior = if names_both(&change) || !bitemporal {
            ValidTimeBounds::ALL_TIME
        } else {
            self.sparse
                .versioned_current_validity(row.database_id, row.tid, row.collection, row.key)?
                .map_or(ValidTimeBounds::ALL_TIME, ValidTimeBounds::from)
        };
        Ok(change.apply_to(prior)?)
    }
}

/// True when `change` replaces both bounds, so the prior interval is unread.
fn names_both(change: &ValidTimeChange) -> bool {
    change.from_ms.is_some() && change.until_ms.is_some()
}
