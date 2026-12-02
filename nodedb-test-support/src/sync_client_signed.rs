// SPDX-License-Identifier: BUSL-1.1

//! Signed delta pushes of the sync test client.
//!
//! The signature covers the session epoch, the target, the delta bytes and
//! the envelope's valid interval.

use crate::sync_client::{DeltaEnvelope, DeltaOutcome, DeltaSignature, SyncTestClient};

/// The valid interval a signed push signs, and the one its envelope sends.
///
/// Each interval is `(valid_from_ms, valid_until_ms)`. Two different
/// intervals model a bound changed in transit. The interval-only flags work
/// the same way: two different flags model a flag flipped in transit.
#[derive(Debug, Clone, Copy)]
pub struct SignedValidTime {
    /// The interval the signature covers.
    pub signed: (Option<i64>, Option<i64>),
    /// The interval the envelope sends.
    pub sent: (Option<i64>, Option<i64>),
    /// The interval-only flag the signature covers.
    pub signed_interval_only: bool,
    /// The interval-only flag the envelope sends.
    pub sent_interval_only: bool,
}

impl SignedValidTime {
    /// Sign and send the same interval, beside a delta with operations.
    pub fn unchanged(interval: (Option<i64>, Option<i64>)) -> Self {
        Self {
            signed: interval,
            sent: interval,
            signed_interval_only: false,
            sent_interval_only: false,
        }
    }

    /// Sign and send the same interval on an interval-only delta.
    pub fn interval_only(interval: (Option<i64>, Option<i64>)) -> Self {
        Self {
            signed_interval_only: true,
            sent_interval_only: true,
            ..Self::unchanged(interval)
        }
    }
}

impl SyncTestClient {
    /// Push one delta signed with the handshake's signing key, on the next
    /// stream sequence number. `user_id` is the session principal's user id,
    /// which the signature binds. The delta signs as this connection's
    /// producer, so the client connects as Lite.
    pub async fn push_signed_delta(
        &mut self,
        user_id: u64,
        collection: &str,
        document_id: &str,
        peer_id: u64,
        mutation_id: u64,
        delta: Vec<u8>,
    ) -> Result<DeltaOutcome, String> {
        self.push_signed_delta_with_valid_time(
            user_id,
            collection,
            document_id,
            (peer_id, mutation_id),
            delta,
            SignedValidTime::unchanged((None, None)),
        )
        .await
    }

    /// [`Self::push_signed_delta`] with an envelope interval. The signature
    /// covers `valid_time.signed`, and the envelope sends `valid_time.sent`.
    /// `ids` is `(peer_id, mutation_id)`.
    pub async fn push_signed_delta_with_valid_time(
        &mut self,
        user_id: u64,
        collection: &str,
        document_id: &str,
        ids: (u64, u64),
        delta: Vec<u8>,
        valid_time: SignedValidTime,
    ) -> Result<DeltaOutcome, String> {
        let (peer_id, mutation_id) = ids;
        if self.delta_signing_key == [0; 32] {
            return Err("the handshake issued no delta signing key".to_string());
        }
        if self.producer_id == 0 {
            return Err("a signed delta needs a producer id: connect as Lite".to_string());
        }
        let seq = self.next_seq;
        self.next_seq += 1;
        let mut signer = nodedb_crdt::DeltaSigner::new();
        signer.register_key(user_id, self.delta_signing_key);
        let (signed_from_ms, signed_until_ms) = valid_time.signed;
        let signature = signer
            .sign_sync_delta(
                user_id,
                self.producer_id,
                seq,
                &nodedb_crdt::SignedSyncDelta {
                    epoch: self.epoch,
                    collection,
                    document_id,
                    delta_bytes: &delta,
                    valid_from_ms: signed_from_ms,
                    valid_until_ms: signed_until_ms,
                    interval_only: valid_time.signed_interval_only,
                },
            )
            .map_err(|e| format!("failed to sign delta for {collection}/{document_id}: {e}"))?;
        let signature = DeltaSignature {
            device_id: self.producer_id,
            signature,
        };
        self.send_delta(
            collection,
            document_id,
            (peer_id, mutation_id, seq),
            delta,
            signature,
            DeltaEnvelope {
                interval_only: valid_time.sent_interval_only,
                ..DeltaEnvelope::interval(valid_time.sent)
            },
        )
        .await
    }
}
