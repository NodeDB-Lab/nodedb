// SPDX-License-Identifier: BUSL-1.1

//! Hold a mirror's entry until the metadata log decides its cut.
//!
//! A mirror's applier commits a cut's data entries first, then proposes the
//! `MirrorCut` that installs the cut's schema. So a replica reaches a data entry
//! before its metadata group raised the cut. The hold runs before the entry is
//! prepared: a Calvin claim, a key check and a stream take happen once the
//! verdict is known, and a skipped entry touches none of them.
//!
//! A waiting entry stays at the front of its group's backlog, so the group's
//! later entries wait behind it in log order. Other groups never wait, and
//! its group's running entries still finish. The pipeline pumps the group again
//! once the cut watch moves.
//!
//! The hold stops a shared data group for every database in it. The stop lasts
//! from the cut's first data entry to the `MirrorCut` apply. A new applier's
//! fence ends it when the former applier died inside a cut.

use nodedb_cluster::METADATA_GROUP_ID;
use nodedb_types::{DatabaseId, MirrorEntryStamp};

use crate::control::array_sync::raft_apply::AppliedPosition;
use crate::control::distributed_applier::propose_tracker::AppliedWrite;
use crate::control::mirror::MirrorVerdict;
use crate::control::state::SharedState;
use crate::control::wal_replication::ReplicatedWrite;
use crate::control::wal_replication::types::MirrorCalvinFloor;

use super::context::ApplyContext;
use super::lane::QueuedEntry;
use super::proposal_gate::EntryOutcome;

/// What the front entry of a group does now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum MirrorTurn {
    /// The entry starts as any entry does.
    Proceed,
    /// The entry stays at the front of its group's backlog.
    Wait,
    /// The entry concludes with no effect, on every replica.
    Skip,
}

/// Decide the front entry of a group.
///
/// The entry's metadata floor comes first. It names a catalog that holds the
/// mirror, so the verdict tells a dropped database from one this node has not
/// created yet.
pub(super) fn mirror_turn(state: &SharedState, queued: &QueuedEntry) -> MirrorTurn {
    let Some(entry) = queued.decoded.as_ref() else {
        return MirrorTurn::Proceed;
    };
    let Some(stamp) = entry.mirror else {
        return MirrorTurn::Proceed;
    };
    if state.applied_index_watcher(METADATA_GROUP_ID).current() < entry.metadata_floor {
        return MirrorTurn::Wait;
    }
    if matches!(entry.write, ReplicatedWrite::MirrorSeal { last: true, .. }) {
        return MirrorTurn::Proceed;
    }
    let database = DatabaseId::new(entry.database_id);
    match state.mirror.cuts.verdict(database, stamp.cut, stamp.epoch) {
        MirrorVerdict::Apply => MirrorTurn::Proceed,
        MirrorVerdict::Wait => MirrorTurn::Wait,
        MirrorVerdict::Skip => MirrorTurn::Skip,
    }
}

/// Apply a mirror's seal: every earlier entry of the group concluded, so the
/// group applied the stamp's cut. The seal also folds the source's fully
/// applied Calvin epochs, which bounds the mirror's ledgers.
///
/// A seal with no stamp names no cut, so it records nothing on every replica.
pub(super) fn apply_mirror_seal(
    ctx: ApplyContext<'_>,
    pos: AppliedPosition,
    database_id: u64,
    stamp: Option<MirrorEntryStamp>,
    calvin_floors: &[MirrorCalvinFloor],
) -> EntryOutcome {
    if let Some(stamp) = stamp {
        for floor in calvin_floors {
            ctx.state
                .calvin
                .applied
                .get_or_create_mirror(database_id, floor.vshard)
                .fold(floor.epoch);
        }
        ctx.state
            .mirror
            .cuts
            .note_seal(DatabaseId::new(database_id), pos.group_id, stamp.cut);
    } else {
        tracing::warn!(
            group_id = pos.group_id,
            log_index = pos.log_index,
            database_id,
            "a mirror seal carries no stamp and records nothing"
        );
    }
    ctx.tracker.complete(
        pos.group_id,
        pos.log_index,
        pos.applied_key,
        Ok(AppliedWrite::new(Vec::new())),
    );
    EntryOutcome::Applied {
        durable: true,
        result: None,
    }
}

#[cfg(test)]
#[path = "mirror_hold_tests.rs"]
mod tests;
