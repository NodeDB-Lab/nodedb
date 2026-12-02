// SPDX-License-Identifier: BUSL-1.1

//! The envelope fields a test delta push sends, and interval-only pushes.
//!
//! An interval-only delta carries no delta bytes. Its envelope names the new
//! valid interval and sets the interval-only flag.

use crate::sync_client::{DeltaOutcome, DeltaSignature, SyncTestClient};

/// The envelope fields one pushed delta sends beside its bytes.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct DeltaEnvelope {
    pub(crate) valid_from_ms: Option<i64>,
    pub(crate) valid_until_ms: Option<i64>,
    pub(crate) interval_only: bool,
}

impl DeltaEnvelope {
    /// An envelope that names `(valid_from_ms, valid_until_ms)` beside a
    /// delta with Loro operations.
    pub(crate) fn interval(valid_time: (Option<i64>, Option<i64>)) -> Self {
        Self {
            valid_from_ms: valid_time.0,
            valid_until_ms: valid_time.1,
            interval_only: false,
        }
    }
}

impl SyncTestClient {
    /// Push one unsigned interval-only delta on the next stream sequence
    /// number: no delta bytes, the envelope interval `valid_time`, and the
    /// interval-only flag set. Wait for its ack or reject. `ids` is
    /// `(peer_id, mutation_id)`.
    pub async fn push_interval_only(
        &mut self,
        collection: &str,
        document_id: &str,
        ids: (u64, u64),
        valid_time: (Option<i64>, Option<i64>),
    ) -> Result<DeltaOutcome, String> {
        let (peer_id, mutation_id) = ids;
        let seq = self.next_seq;
        self.next_seq += 1;
        let unsigned = DeltaSignature {
            device_id: 0,
            signature: [0; 32],
        };
        self.send_delta(
            collection,
            document_id,
            (peer_id, mutation_id, seq),
            Vec::new(),
            unsigned,
            DeltaEnvelope {
                interval_only: true,
                ..DeltaEnvelope::interval(valid_time)
            },
        )
        .await
    }
}
