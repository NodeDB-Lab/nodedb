// SPDX-License-Identifier: BUSL-1.1

//! Delta push: bounded envelope validation, rate limit, CRC32C integrity, replay dedup.
//!
//! Exact RLS is evaluated later by CRDT admission against the authoritative
//! post-merge preview, never against raw attacker-controlled delta bytes.

use std::sync::Mutex;
use std::time::Instant;

use tracing::{debug, warn};

use crate::control::security::audit::AuditLog;
use crate::control::security::rls::RlsPolicyStore;

use super::super::dlq::{DlqEnqueueParams, SyncDlq, ViolationType};
use super::super::security::{SyncRejectionReason, log_silent_rejection};
use super::super::wire::*;
use super::state::SyncSession;

impl SyncSession {
    /// Process a delta push: validate, enforce security, and prepare
    /// for WAL commit. Returns `Some(SyncFrame)` with DeltaAck /
    /// DeltaReject, `None` when the mutation is silently dropped
    /// (security rejection).
    pub fn handle_delta_push(
        &mut self,
        msg: &DeltaPushMsg,
        _rls_store: Option<&RlsPolicyStore>,
        audit_log: Option<&Mutex<AuditLog>>,
        dlq: Option<&Mutex<SyncDlq>>,
    ) -> Option<SyncFrame> {
        self.last_activity = Instant::now();

        if !self.authenticated {
            self.mutations_rejected += 1;
            let reject = DeltaRejectMsg {
                mutation_id: msg.mutation_id,
                reason: "not authenticated".into(),
                compensation: Some(CompensationHint::PermissionDenied),
            };
            return SyncFrame::try_encode(SyncMessageType::DeltaReject, &reject);
        }

        // An interval-only delta carries no bytes, and every other delta
        // carries some. Either mismatch is refused before any other check.
        if msg.delta.is_empty() && !msg.interval_only {
            self.mutations_rejected += 1;
            let reject = DeltaRejectMsg {
                mutation_id: msg.mutation_id,
                reason: "empty delta".into(),
                compensation: None,
            };
            return SyncFrame::try_encode(SyncMessageType::DeltaReject, &reject);
        }
        if msg.interval_only && !msg.delta.is_empty() {
            self.mutations_rejected += 1;
            let detail = format!(
                "the interval-only delta for {}/{} carries {} delta bytes; send the interval \
                 alone or clear the flag",
                msg.collection,
                msg.document_id,
                msg.delta.len()
            );
            let reject = DeltaRejectMsg {
                mutation_id: msg.mutation_id,
                reason: detail.clone(),
                compensation: Some(CompensationHint::Custom {
                    constraint: CompensationHint::INTERVAL_ONLY.into(),
                    detail,
                }),
            };
            return SyncFrame::try_encode(SyncMessageType::DeltaReject, &reject);
        }

        if msg.delta.len() > nodedb_crdt::DEFAULT_MAX_DELTA_BYTES {
            self.mutations_rejected += 1;
            let reject = DeltaRejectMsg {
                mutation_id: msg.mutation_id,
                reason: "CRDT delta exceeds maximum size".into(),
                compensation: Some(CompensationHint::IntegrityViolation),
            };
            return SyncFrame::try_encode(SyncMessageType::DeltaReject, &reject);
        }

        // CRC32C integrity check. Every client computes the checksum.
        let computed = crc32c::crc32c(&msg.delta);
        if computed != msg.checksum {
            self.mutations_rejected += 1;
            warn!(
                session = %self.session_id,
                mutation_id = msg.mutation_id,
                expected = msg.checksum,
                computed,
                "CRC32C checksum mismatch on delta payload"
            );
            let reject = DeltaRejectMsg {
                mutation_id: msg.mutation_id,
                reason: format!(
                    "CRC32C mismatch: expected {:#010x}, computed {:#010x}",
                    msg.checksum, computed
                ),
                compensation: Some(CompensationHint::IntegrityViolation),
            };
            return SyncFrame::try_encode(SyncMessageType::DeltaReject, &reject);
        }

        // Update device metadata peer_id on first delta.
        if self.device_metadata.peer_id == 0 {
            self.device_metadata.peer_id = msg.peer_id;
        }

        // Replay deduplication is handled durably by the Data-Plane idempotent
        // gate (`sync_admit`) keyed on the producer-assigned (producer_id,
        // stream_id, seq). For unfenced clients (producer_id == 0) Loro merge is
        // idempotent, so a re-applied delta converges to the same state. No
        // in-memory per-session dedup map is needed (it could not survive a
        // reconnect anyway).
        let identity = match &self.identity {
            Some(id) => id.clone(),
            None => {
                self.mutations_rejected += 1;
                let reject = DeltaRejectMsg {
                    mutation_id: msg.mutation_id,
                    reason: "identity not established".into(),
                    compensation: Some(CompensationHint::PermissionDenied),
                };
                return SyncFrame::try_encode(SyncMessageType::DeltaReject, &reject);
            }
        };

        // Rate limiting.
        if let Err(retry_after_ms) = self.rate_limiter.try_acquire() {
            let reason = SyncRejectionReason::RateLimited { retry_after_ms };
            if let Some(audit) = audit_log {
                log_silent_rejection(audit, &self.session_id, &identity, msg, &reason);
            }
            if let Some(q) = dlq {
                let mut q = q.lock().unwrap_or_else(|p| p.into_inner());
                q.enqueue(DlqEnqueueParams {
                    session_id: self.session_id.clone(),
                    tenant_id: identity.tenant_id.as_u64(),
                    username: identity.username.clone(),
                    collection: msg.collection.clone(),
                    document_id: msg.document_id.clone(),
                    mutation_id: msg.mutation_id,
                    peer_id: msg.peer_id,
                    delta: msg.delta.clone(),
                    violation_type: ViolationType::RateLimited,
                    compensation: Some(CompensationHint::RateLimited { retry_after_ms }),
                    device_metadata: self.device_metadata.clone(),
                });
            }
            self.mutations_silent_dropped += 1;
            return None;
        }

        // Raw delta bytes do not describe the post-merge row. The admission
        // policy receives the authoritative preview and performs exact RLS
        // before WAL.

        self.mutations_processed += 1;

        debug!(
            session = %self.session_id,
            collection = %msg.collection,
            doc = %msg.document_id,
            mutation_id = msg.mutation_id,
            delta_bytes = msg.delta.len(),
            "delta push accepted"
        );

        let clock_skew_warning_ms = compute_clock_skew_warning(msg.device_sent_ms);
        if let Some(skew) = clock_skew_warning_ms {
            warn!(
                session = %self.session_id,
                mutation_id = msg.mutation_id,
                skew_ms = skew,
                "device clock skew exceeds 24h tolerance"
            );
        }

        // Provisional: the delta has passed envelope validation and been
        // admitted, but the durable apply has not run yet and may still refuse
        // it. Claiming `Applied` here would let a sender retire a write that
        // never landed, so this reports `Accepted` and the caller overwrites
        // the status with the real outcome once the Data Plane replies.
        let ack = DeltaAckMsg {
            mutation_id: msg.mutation_id,
            lsn: 0,
            clock_skew_warning_ms,
            applied_seq: 0,
            status: nodedb_types::sync::wire::AckStatus::Accepted,
        };
        SyncFrame::try_encode(SyncMessageType::DeltaAck, &ack)
    }
}

impl SyncSession {
    /// Record the terminal outcome of a delta whose refusal or success was
    /// decided downstream of [`Self::handle_delta_push`].
    ///
    /// The durable apply runs outside the session, so without this the session
    /// counters can only ever see admission — which is how a session that
    /// applied one write out of hundreds still closed reporting
    /// `rejected=0`. Every terminal frame returned to the client is routed
    /// through here so the close line reflects what actually happened.
    pub fn record_delta_outcome(&mut self, frame: &SyncFrame) {
        match frame.msg_type {
            SyncMessageType::DeltaReject => {
                self.mutations_rejected += 1;
            }
            SyncMessageType::DeltaAck => {
                let Some(ack) = frame.decode_body::<DeltaAckMsg>() else {
                    // An ack we cannot read is not evidence of an apply.
                    self.mutations_not_applied += 1;
                    return;
                };
                match ack.status {
                    AckStatus::Applied => self.mutations_applied += 1,
                    // A duplicate applied nothing — its operations were already
                    // there. Counting it as an apply is what made a session
                    // whose every delta was discarded close indistinguishable
                    // from one that landed every write.
                    AckStatus::Duplicate => self.mutations_deduplicated += 1,
                    // `Gap` is a retryable refusal: nothing applied, and the
                    // client is expected to re-push. It belongs with the other
                    // not-applied outcomes, not with the rejections — counting
                    // it as rejected is what made a held stream look like a
                    // permanent refusal in the session's close line.
                    AckStatus::Accepted | AckStatus::Fenced | AckStatus::Gap { .. } => {
                        self.mutations_not_applied += 1
                    }
                    AckStatus::Rejected { .. } => self.mutations_rejected += 1,
                }
            }
            _ => {}
        }
    }

    /// Record what the CRDT admission preview measured about one delta before
    /// it was applied.
    ///
    /// The ack says what the server decided; this says what the delta actually
    /// carried. Only the second can distinguish a client whose writes are being
    /// discarded from one that is merely re-sending history, because both
    /// produce the same ack.
    pub fn record_delta_admission(&mut self, trimmed_ops: u64) {
        self.ops_trimmed = self.ops_trimmed.saturating_add(trimmed_ops);
    }
}

/// Return `Some(skew_ms)` when the device send time deviates from the
/// Origin wall clock by more than 24 hours. Returning `None` inside
/// tolerance keeps the ack payload small on the common path.
fn compute_clock_skew_warning(device_ms: i64) -> Option<i64> {
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0);
    let skew = now_ms - device_ms;
    const TOLERANCE_MS: i64 = 24 * 60 * 60 * 1000;
    if skew.abs() > TOLERANCE_MS {
        Some(skew)
    } else {
        None
    }
}

#[cfg(test)]
#[path = "delta_tests.rs"]
mod tests;
