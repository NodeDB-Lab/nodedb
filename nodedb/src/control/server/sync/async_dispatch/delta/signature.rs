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
mod tests {
    use super::*;

    fn delta() -> DeltaPushMsg {
        DeltaPushMsg {
            collection: "orders".into(),
            document_id: "order-1".into(),
            delta: Vec::new(),
            peer_id: 1,
            mutation_id: 42,
            device_id: 0,
            delta_signature: [0; 32],
            collection_incarnation: nodedb_types::Hlc::new(1_000, 0),
            checksum: 0,
            valid_from_ms: None,
            valid_until_ms: None,
            interval_only: false,
            device_sent_ms: 0,
            producer_id: 0,
            epoch: 0,
            seq: 0,
        }
    }

    #[test]
    fn required_signing_rejects_unsigned_delta() {
        assert!(!delta_signature_valid(
            &delta(),
            7,
            Some(&[0x42; 32]),
            9,
            3,
            true,
        ));
        assert!(delta_signature_valid(&delta(), 7, None, 0, 0, false));
    }

    #[test]
    fn signature_binds_payload_user_device_and_sequence() {
        let key = [0x42; 32];
        let mut signer = nodedb_crdt::DeltaSigner::new();
        signer.register_key(7, key);
        let mut msg = delta();
        msg.delta = b"exact delta".to_vec();
        msg.device_id = 9;
        msg.seq = 11;
        msg.valid_from_ms = Some(100);
        msg.valid_until_ms = Some(200);
        msg.delta_signature = signer
            .sign_sync_delta(7, msg.device_id, msg.seq, &signed_input(&msg, 3))
            .expect("sign");
        assert!(delta_signature_valid(&msg, 7, Some(&key), 9, 3, true));

        let mut tampered = msg.clone();
        tampered.delta.push(0);
        assert!(!delta_signature_valid(&tampered, 7, Some(&key), 9, 3, true));
        // The interval is signed: a bound changed in transit fails.
        let mut moved = msg.clone();
        moved.valid_until_ms = Some(300);
        assert!(!delta_signature_valid(&moved, 7, Some(&key), 9, 3, true));
        let mut dropped = msg.clone();
        dropped.valid_from_ms = None;
        dropped.valid_until_ms = None;
        assert!(!delta_signature_valid(&dropped, 7, Some(&key), 9, 3, true));
        assert!(!delta_signature_valid(&msg, 8, Some(&key), 9, 3, true));
        assert!(!delta_signature_valid(&msg, 7, Some(&key), 10, 3, true));
        assert!(!delta_signature_valid(&msg, 7, Some(&key), 9, 4, true));
    }

    /// The interval-only flag is signed: a flag flipped in transit fails.
    #[test]
    fn signature_binds_the_interval_only_flag() {
        let key = [0x42; 32];
        let mut signer = nodedb_crdt::DeltaSigner::new();
        signer.register_key(7, key);
        let mut msg = delta();
        msg.device_id = 9;
        msg.seq = 12;
        msg.valid_from_ms = Some(100);
        msg.valid_until_ms = Some(300);
        msg.interval_only = true;
        msg.delta_signature = signer
            .sign_sync_delta(7, msg.device_id, msg.seq, &signed_input(&msg, 3))
            .expect("sign");
        assert!(delta_signature_valid(&msg, 7, Some(&key), 9, 3, true));

        let mut flipped = msg.clone();
        flipped.interval_only = false;
        assert!(!delta_signature_valid(&flipped, 7, Some(&key), 9, 3, true));
    }
}
