// SPDX-License-Identifier: Apache-2.0

//! Columns an open transaction added to a collection and has not committed.

use nodedb_types::columnar::ColumnDef;
use nodedb_types::id::TxnId;

/// The columns transaction `txn` added and has not committed.
///
/// A core never widens a live engine with one, so a ROLLBACK leaves no trace
/// of it. Only `txn` reads and writes the columns: its staged rows store
/// them, and its reads of committed rows read their backfill. Every other
/// transaction and session sees the committed columns only. The COMMIT's
/// register lists the columns in `added_columns`.
#[derive(
    Debug,
    Clone,
    PartialEq,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct PendingColumns {
    /// The transaction that added the columns.
    pub txn: TxnId,
    /// The added columns, with their declared type and backfill.
    pub columns: Vec<ColumnDef>,
}

impl PendingColumns {
    /// Whether column `name` is one of the pending columns.
    pub fn holds(&self, name: &str) -> bool {
        self.columns.iter().any(|c| c.name == name)
    }

    /// The pending columns `txn` reads and writes: all of them for the
    /// owning transaction, none for any other.
    pub fn visible_to(pending: Option<&Self>, txn: Option<TxnId>) -> &[ColumnDef] {
        match (pending, txn) {
            (Some(pending), Some(txn)) if pending.txn == txn => &pending.columns,
            _ => &[],
        }
    }
}
