// SPDX-License-Identifier: BUSL-1.1

//! The exact version key a CRDT row projection stores.
//!
//! A CRDT write's WAL record carries the write's system-time ordinal. The
//! live apply and every replay of the record run with that ordinal in
//! `ApplyScope::replicated_ordinal`. The projection stamps its version at
//! exactly that ordinal, through `ApplyScope::bitemporal_stamps`, as a
//! stamped document redo does. Its valid interval resolves against the
//! version strictly below the ordinal. So a replay of a record whose version
//! the sparse store already holds overwrites the identical key. It never
//! appends a second version.

use nodedb_physical::physical_plan::ValidTimeChange;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::valid_time::ValidTimeRow;
use crate::data::executor::handlers::transaction::overlay::BitemporalStamp;

impl CoreLoop {
    /// The stamp the projection of `row` stores its version at, or `None`
    /// when the apply carries no record ordinal. A task without a WAL record
    /// has none, and its version takes a fresh ordinal.
    pub(super) fn crdt_record_stamp(
        &self,
        txn: &redb::WriteTransaction,
        row: ValidTimeRow<'_>,
        valid_time: ValidTimeChange,
    ) -> crate::Result<Option<BitemporalStamp>> {
        let Some(sys_from) = self.apply_scope.replicated_ordinal else {
            return Ok(None);
        };
        let bitemporal = self.install_is_bitemporal(row.database_id, row.tid, row.collection)?;
        let bounds =
            self.resolve_valid_time_below_in_txn(txn, row, bitemporal, valid_time, sys_from)?;
        self.observe_bitemporal_ordinal(sys_from);
        Ok(Some(BitemporalStamp {
            sys_from,
            valid_from_ms: bounds.from_ms,
            valid_until_ms: bounds.until_ms,
        }))
    }
}
