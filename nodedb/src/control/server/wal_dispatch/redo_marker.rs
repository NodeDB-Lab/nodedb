// SPDX-License-Identifier: BUSL-1.1

//! The WAL payload of a committed redo's `TransactionRedo` record.
//!
//! A whole record's WAL copy carries the materialized-sum targets its
//! install folds with: the plan's `sum_targets`, the field the Data Plane
//! install reads. The fold rows become durable only with the install's
//! stored write set, and a crash can cut that write set after this record is
//! durable. Boot then folds the record from the targets its WAL copy holds,
//! the same targets on every replica and at every restart. It carries the
//! plan's `pins` the same way, so boot judges the record under the config
//! content the proposer pinned.
//!
//! A stream marker's plan carries the row changes the Control-Plane change
//! stream publishes. The chunk records hold the same changes, and every
//! whole-WAL reader rebuilds the marker from them. So the marker's WAL record
//! holds its reference alone, and stays one small record however many rows
//! the stream changes. Its sum targets and pins ride the stream content's
//! header, which the install reads them from.

use std::borrow::Cow;

use nodedb_physical::physical_plan::{RedoPins, RedoSumTargets};

use crate::wal::{RedoRecord, RedoStreamRef};

/// What the WAL record of a committed redo holds.
pub(super) struct RedoWalPayload<'a> {
    pub bytes: Cow<'a, [u8]>,
    /// The redo is a stream marker.
    pub stream_marker: bool,
}

/// The bytes the WAL record of the redo `redo` holds. `sum_targets` is the
/// resolution the install of `redo` folds with. `pins` is the config
/// content its validate is judged under.
pub(super) fn redo_wal_payload<'a>(
    redo: &'a [u8],
    sum_targets: &[RedoSumTargets],
    pins: &RedoPins,
) -> crate::Result<RedoWalPayload<'a>> {
    let mut record = RedoRecord::from_bytes(redo)?;
    if RedoStreamRef::of_marker(&record)?.is_some() {
        let bytes = if record.row_changes.is_empty() {
            Cow::Borrowed(redo)
        } else {
            record.row_changes = Vec::new();
            Cow::Owned(record.to_bytes()?)
        };
        return Ok(RedoWalPayload {
            bytes,
            stream_marker: true,
        });
    }
    let bytes = if record.sum_targets.as_slice() == sum_targets && record.pins == *pins {
        Cow::Borrowed(redo)
    } else {
        record.sum_targets = sum_targets.to_vec();
        record.pins = pins.clone();
        Cow::Owned(record.to_bytes()?)
    };
    Ok(RedoWalPayload {
        bytes,
        stream_marker: false,
    })
}

#[cfg(test)]
#[path = "redo_marker_tests.rs"]
mod tests;
