// SPDX-License-Identifier: BUSL-1.1

//! Synthetic [`TxnId`] derivation for Calvin static-execute staging.
//!
//! Calvin transactions never run `BEGIN`, so they never mint a session
//! `TxnId` from the per-core monotonic counter (`TxnId::new(1)`,
//! `TxnId::new(2)`, ... — see the session-BEGIN allocator). To stage a
//! Calvin write plan into the shared `txn_overlays` map (keyed by `TxnId`),
//! this module derives a synthetic id directly from the write's own
//! `(epoch, position, vshard)` identity — the same triple
//! [`crate::data::executor::core_loop::CoreLoop::execute_calvin_execute_static`]
//! already uses to key `commit_pending`.
//!
//! Collision safety with session-minted ids: bit 63 is always set here and
//! never set by the session allocator (a plain incrementing counter starting
//! at 1), so the two id spaces are disjoint by construction — not by
//! magnitude coincidence.
//!
//! Bit layout (MSB to LSB), 64 bits total:
//! - bit 63: reserved marker, always `1`
//! - bits 62..30 (33 bits): `epoch`
//! - bits 29..10 (20 bits): `position`
//! - bits 9..0 (10 bits): `vshard`
//!
//! Any field that does not fit its allotted width is REJECTED with a typed
//! error rather than silently truncated — silent truncation would let two
//! distinct `(epoch, position, vshard)` triples collide on the same
//! synthetic `TxnId` and corrupt each other's staged overlay.

use crate::types::{TxnId, VShardId};

const VSHARD_BITS: u32 = VShardId::BITS as u32;
const POSITION_BITS: u32 = 20;
const EPOCH_BITS: u32 = 33;

// The marker bit and the three fields fill the id exactly.
const _: () = assert!(1 + EPOCH_BITS + POSITION_BITS + VSHARD_BITS == 64);

const VSHARD_MAX: u32 = VShardId::COUNT;
const POSITION_MAX: u32 = 1 << POSITION_BITS;
const EPOCH_MAX: u64 = 1 << EPOCH_BITS;

const RESERVED_MARKER: u64 = 1 << 63;

/// Derive a synthetic, collision-free [`TxnId`] for a Calvin static-execute
/// write plan from its `(epoch, position, vshard)` identity.
///
/// Returns `Err` (rather than truncating) if any field exceeds its allotted
/// bit width, since a truncated field would silently alias a different
/// transaction's synthetic id.
pub(in crate::data::executor) fn calvin_synthetic_txn_id(
    epoch: u64,
    position: u32,
    vshard: u32,
) -> crate::Result<TxnId> {
    if epoch >= EPOCH_MAX {
        return Err(crate::Error::Internal {
            detail: format!(
                "calvin synthetic txn id: epoch {epoch} exceeds the {EPOCH_BITS}-bit range"
            ),
        });
    }
    if position >= POSITION_MAX {
        return Err(crate::Error::Internal {
            detail: format!(
                "calvin synthetic txn id: position {position} exceeds the \
                 {POSITION_BITS}-bit range"
            ),
        });
    }
    if vshard >= VSHARD_MAX {
        return Err(crate::Error::Internal {
            detail: format!(
                "calvin synthetic txn id: vshard {vshard} exceeds the {VSHARD_BITS}-bit range"
            ),
        });
    }

    let epoch_field = epoch << (POSITION_BITS + VSHARD_BITS);
    let position_field = u64::from(position) << VSHARD_BITS;
    let vshard_field = u64::from(vshard);

    Ok(TxnId::new(
        RESERVED_MARKER | epoch_field | position_field | vshard_field,
    ))
}

#[cfg(test)]
#[path = "calvin_txn_id_tests.rs"]
mod tests;
