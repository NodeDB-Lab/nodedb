// SPDX-License-Identifier: BUSL-1.1

//! What the sync gate decides about one peer delta, and the ack status an
//! admission decision reports on its own.

use nodedb_types::sync::violation::ViolationType;
use nodedb_types::sync::wire::AckStatus;

use crate::data::executor::sync_gate::SyncAdmit;
use crate::engine::crdt::tenant_state::ValidatedApplyOutcome;

/// What the gate decided about one peer delta.
pub(super) enum GateDisposition {
    /// The delta is authoritative state now.
    Applied,
    /// Every operation the delta carried was already in this document, so the
    /// applied state did not move. The sender may retire the write — the
    /// operations are present — but calling it `Applied` would claim this
    /// delta put them there, which is the one thing that makes a peer-id
    /// collision indistinguishable from an idempotent replay.
    Deduplicated,
    /// Nothing was applied and the identical delta at the same seq is expected
    /// to succeed later. The high-water-mark is held back so the re-push is
    /// admitted rather than deduplicated.
    Retryable,
    /// Nothing was applied and nothing on this node records the delta. The
    /// refusal is an error, so the frame's record is cancelled, and the mark
    /// is held so the re-push at the same seq is admitted.
    NotApplied,
    /// The delta will never apply. The sender must compensate, and the
    /// high-water-mark advances so it cannot wedge the stream.
    Terminal(ViolationType),
}

/// Whether the constraint fence let the delta through to validation.
pub(super) enum GateOutcome {
    Pending { installed: u64 },
    Applied(ValidatedApplyOutcome),
}

/// The ack status an admission decision reports directly, or `None` when the
/// decision is [`SyncAdmit::Apply`] and the real status depends on what the
/// apply produces.
pub(super) fn ack_status_for(admit: &SyncAdmit) -> Option<AckStatus> {
    match admit {
        SyncAdmit::Apply => None,
        SyncAdmit::Duplicate => Some(AckStatus::Duplicate),
        SyncAdmit::Fenced => Some(AckStatus::Fenced),
        SyncAdmit::Gap { expected } => Some(AckStatus::Gap {
            expected: *expected,
        }),
    }
}
