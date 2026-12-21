// SPDX-License-Identifier: BUSL-1.1

//! Raise a session commit's redo stamps to the ordinal its record stamps,
//! before the record is appended.
//!
//! A session commit's resolve stamps its versions from the core clock, and
//! no reservation covers those stamps. The record's ordinal is reserved from
//! the moment the leader's write gate draws it until the record installed
//! on the leader. Every version the record installs takes at least that
//! ordinal (`RedoRecord::raise_stamps_to`), so no read cut closes between a
//! version's stamp and its install.
//!
//! A Calvin slice stamps the transaction's ordinal, and a RESTORE keeps each
//! version's historical system time: neither is raised.

use nodedb_physical::physical_plan::{MetaOp, RedoOrigin};

use crate::bridge::envelope::PhysicalPlan;
use crate::wal::{RedoRecord, RedoStreamRef};

/// Raise the stamps of `plan`'s redo to `ordinal` when `plan` installs a
/// session commit's redo. Every other plan stays as it is.
///
/// The funnel calls it once the write's ordinal is fixed and before the
/// write's WAL record exists, so the record holds the raised stamps.
///
/// A whole record's bytes also take the plan's `sum_targets` and `pins`.
/// So the WAL append stores the bytes as they are, with no second encode.
///
/// `Err` when the redo does not decode or re-encode.
pub fn floor_redo_stamps(plan: &mut PhysicalPlan, ordinal: Option<i64>) -> crate::Result<()> {
    let Some(floor) = ordinal else {
        return Ok(());
    };
    let PhysicalPlan::Meta(MetaOp::ApplyTransactionRedo {
        redo,
        sum_targets,
        origin: RedoOrigin::Commit,
        calvin: None,
        pins,
        ..
    }) = plan
    else {
        return Ok(());
    };
    let mut record = RedoRecord::from_bytes(redo)?;
    if record.calvin_stamp.is_some() {
        return Ok(());
    }
    // A stream marker's versions sit in its chunks: the reference carries
    // the floor, and every install and replay raises them to it.
    if let Some(mut reference) = RedoStreamRef::of_marker(&record)? {
        reference.stamp_floor = Some(floor);
        reference.store_in(&mut record)?;
        *redo = record.to_bytes()?;
        return Ok(());
    }
    let raised = record.raise_stamps_to(floor)?;
    // A whole record's WAL copy holds the targets and pins its install uses.
    // Writing them in this encode lets the WAL append store these bytes.
    let folds = record.sum_targets != *sum_targets || record.pins != *pins;
    if folds {
        record.sum_targets = sum_targets.clone();
        record.pins = pins.clone();
    }
    if raised || folds {
        *redo = record.to_bytes()?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "redo_floor_tests.rs"]
mod tests;
