// SPDX-License-Identifier: BUSL-1.1

//! The change events of a committed transaction: the net change of every row
//! its redo record writes.
//!
//! Every producer of a committed redo record names each row it changes in the
//! record's `row_changes` (see [`crate::wal::redo::row_changes`]): the
//! transaction resolve for every engine, and the restore and clone re-issues
//! for the rows they install. The events come from those entries alone, so an
//! update publishes `Update`, several writes to one row publish once with
//! their net kind, and no kind is inferred from a sub-op's record type.

use nodedb_types::RowIdentity;

use crate::control::change_stream::ChangeOperation;
use crate::wal::{EVERY_ROW, RedoRowChange, RedoRowKind};

use super::extract::{WriteChangeMeta, every_row};

/// One change per row the `TransactionRedo` payload `redo` names. A payload
/// that does not decode yields none: the Data Plane refuses it, so it
/// installs nothing.
pub(super) fn redo_change_meta(redo: &[u8]) -> Vec<WriteChangeMeta> {
    let Ok(record) = crate::wal::RedoRecord::from_bytes(redo) else {
        return Vec::new();
    };
    record
        .row_changes
        .into_iter()
        .filter_map(named_row_change)
        .collect()
}

/// The change a named row publishes. A row with no net change publishes
/// nothing. A chunked redo's row changes publish through it page by page.
pub(super) fn named_row_change(change: RedoRowChange) -> Option<WriteChangeMeta> {
    let operation = match change.kind {
        RedoRowKind::Insert => ChangeOperation::Insert,
        RedoRowKind::Update => ChangeOperation::Update,
        RedoRowKind::Delete => ChangeOperation::Delete,
        RedoRowKind::NoChange => return None,
    };
    let identity = if change.row == EVERY_ROW {
        every_row()
    } else {
        RowIdentity::from_user_key(change.row)
    };
    Some((change.collection, identity, operation))
}

#[cfg(test)]
#[path = "redo_tests.rs"]
mod tests;
