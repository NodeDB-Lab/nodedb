// SPDX-License-Identifier: BUSL-1.1

//! Delta signature verification against the session's handshake-bound identity.

use super::super::super::wire::DeltaPushMsg;

pub(super) fn delta_signature_valid(
    delta_msg: &DeltaPushMsg,
    user_id: u64,
    session_signing_key: Option<&[u8; 32]>,
    session_producer_id: u64,
    session_epoch: u64,
    signing_required: bool,
) -> bool {
    let signed = delta_msg.delta_signature != [0; 32];
    if !signed {
        return !signing_required;
    }
    if session_producer_id == 0 || delta_msg.device_id != session_producer_id {
        return false;
    }
    session_signing_key.is_some_and(|key| {
        let mut verifier = nodedb_crdt::DeltaSigner::new();
        verifier.register_key(user_id, *key);
        verifier
            .verify_sync_delta(
                user_id,
                session_producer_id,
                delta_msg.seq,
                &signed_input(delta_msg, session_epoch),
                &delta_msg.delta_signature,
            )
            .is_ok()
    })
}

/// The parts of `delta_msg` its signature covers, the envelope interval and
/// the interval-only flag included, under the session epoch `epoch`.
fn signed_input(delta_msg: &DeltaPushMsg, epoch: u64) -> nodedb_crdt::SignedSyncDelta<'_> {
    nodedb_crdt::SignedSyncDelta {
        epoch,
        collection: &delta_msg.collection,
        document_id: &delta_msg.document_id,
        delta_bytes: &delta_msg.delta,
        valid_from_ms: delta_msg.valid_from_ms,
        valid_until_ms: delta_msg.valid_until_ms,
        interval_only: delta_msg.interval_only,
    }
}

#[cfg(test)]
#[path = "signature_tests.rs"]
mod tests;
