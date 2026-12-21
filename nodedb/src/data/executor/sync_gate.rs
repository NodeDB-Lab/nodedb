// SPDX-License-Identifier: BUSL-1.1

//! Data-Plane idempotency gate for inbound sync frames.
//!
//! Each Data Plane core maintains two per-core maps:
//!
//! - `sync_hwm`: `(producer_id, stream_id) → last_applied_seq`
//! - `producer_epoch_floor`: `producer_id → highest_epoch_seen`
//!
//! Before applying a sync frame, the ingest handler calls [`CoreLoop::sync_admit`]
//! with the frame's [`SyncProvenance`]. Only [`SyncAdmit::Apply`] frames should be
//! written to the WAL and applied to engine state. After WAL durability the handler
//! calls [`CoreLoop::sync_commit`] to advance the HWM.
//!
//! Producer `0` is the local sentinel. A SQL write carries the empty
//! provenance, and a sync session whose handshake carried no Lite identity is
//! unfenced. Neither takes part in producer sequencing.

use nodedb_types::sync::wire::{AckStatus, SyncAckResult, SyncProvenance};

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;

/// Decision returned by [`CoreLoop::sync_admit`].
///
/// The caller must match exhaustively — no `_ =>` default.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SyncAdmit {
    /// Frame is new and in-order: apply it to engine state, then call `sync_commit`.
    Apply,
    /// Frame has already been applied (`seq <= hwm`): ACK without reapplying.
    Duplicate,
    /// Frame's epoch is below the known floor for this producer: discard silently.
    Fenced,
    /// Frame skipped one or more sequence numbers: gap detected.
    Gap {
        /// The sequence number the receiver expected next.
        expected: u64,
    },
}

/// Map a [`SyncAdmit`] decision to the wire [`AckStatus`] for non-Apply arms.
///
/// Apply is intentionally excluded — callers construct `AckStatus::Applied`
/// themselves after a successful engine write and HWM advance.
pub(in crate::data::executor) fn ack_status_from_admit(d: &SyncAdmit) -> AckStatus {
    match d {
        SyncAdmit::Apply => AckStatus::Applied,
        SyncAdmit::Duplicate => AckStatus::Duplicate,
        SyncAdmit::Fenced => AckStatus::Fenced,
        SyncAdmit::Gap { expected } => AckStatus::Gap {
            expected: *expected,
        },
    }
}

impl CoreLoop {
    /// Classify a sync frame without changing epoch fencing or the HWM.
    ///
    /// This is the side-effect-free half of [`Self::sync_admit`]. Callers that
    /// must validate another precondition before consuming a newer producer
    /// epoch use it first; normal ingest must use `sync_admit` to retain the
    /// monotonic epoch-floor update.
    pub(in crate::data::executor) fn sync_classify(&self, prov: &SyncProvenance) -> SyncAdmit {
        // Producer zero is the local/unidentified sentinel and is deliberately
        // outside the producer sequencing protocol.
        if prov.producer_id == 0 {
            return SyncAdmit::Apply;
        }

        let floor = self
            .producer_epoch_floor
            .get(&prov.producer_id)
            .copied()
            .unwrap_or(0);
        if prov.epoch < floor {
            return SyncAdmit::Fenced;
        }

        let hwm = self
            .sync_hwm
            .get(&(prov.producer_id, prov.stream_id))
            .copied()
            .unwrap_or(0);
        if prov.seq <= hwm {
            return SyncAdmit::Duplicate;
        }
        if prov.seq > hwm + 1 {
            return SyncAdmit::Gap { expected: hwm + 1 };
        }
        SyncAdmit::Apply
    }

    /// Admit a sync frame and fence-forward a newer producer epoch.
    ///
    /// Every non-fenced frame from a newer epoch advances the epoch floor
    /// immediately. HWM advancement is the caller's post-durability step.
    pub(in crate::data::executor) fn sync_admit(&mut self, prov: &SyncProvenance) -> SyncAdmit {
        let admit = self.sync_classify(prov);
        if prov.producer_id != 0
            && !matches!(admit, SyncAdmit::Fenced)
            && self
                .producer_epoch_floor
                .get(&prov.producer_id)
                .copied()
                .unwrap_or(0)
                < prov.epoch
        {
            self.producer_epoch_floor
                .insert(prov.producer_id, prov.epoch);
        }
        admit
    }

    /// Epoch-only fence check for engines that use their own dedup/ordering mechanism
    /// (e.g. the Array engine's HLC `already_seen` dedup).
    ///
    /// Unlike [`CoreLoop::sync_admit`], this does **not** check `seq` or the HWM.
    /// It is additive: the engine's native dedup continues to operate unchanged.
    ///
    /// Logic:
    /// 1. Look up `producer_epoch_floor[producer_id]` (default 0).
    /// 2. If `prov.epoch < floor` → return `false` (FENCED, no state change).
    /// 3. If `prov.epoch > floor` → advance the floor and return `true`.
    /// 4. If equal → return `true` (same generation, not fenced).
    pub(in crate::data::executor) fn sync_fence(&mut self, prov: &SyncProvenance) -> bool {
        // Unidentified producer (sentinel 0) is never fenced — see `sync_admit`.
        if prov.producer_id == 0 {
            return true;
        }

        let floor = self
            .producer_epoch_floor
            .get(&prov.producer_id)
            .copied()
            .unwrap_or(0);

        if prov.epoch < floor {
            return false;
        }

        if prov.epoch > floor {
            self.producer_epoch_floor
                .insert(prov.producer_id, prov.epoch);
        }

        true
    }

    /// Advance the sync HWM for `(producer_id, stream_id)` to `max(current, prov.seq)`.
    ///
    /// Must be called by Stage-3 ingest handlers **only after** the corresponding
    /// `SyncSeqAdvance` WAL record has been durably committed (fsync'd and Raft-quorum'd
    /// where applicable). Calling before durability leaves the HWM ahead of the WAL and
    /// breaks post-crash deduplication.
    ///
    /// Callers wired in Stage 3; HWM advance via `sync_commit` post-WAL-commit.
    pub(in crate::data::executor) fn sync_commit(&mut self, prov: &SyncProvenance) {
        // Never track the unidentified-producer sentinel — see `sync_admit`.
        if prov.producer_id == 0 {
            return;
        }
        let entry = self
            .sync_hwm
            .entry((prov.producer_id, prov.stream_id))
            .or_insert(0);
        if prov.seq > *entry {
            *entry = prov.seq;
        }
    }

    /// Build the `Response` carrying a msgpack-encoded [`SyncAckResult`] for a
    /// processed sync frame.
    ///
    /// Centralises the gate-ack reply that every engine ingest handler returns
    /// (vector / spatial / fts / timeseries / columnar), so the encoding and the
    /// failure behaviour stay identical across engines. A serialisation failure
    /// is surfaced as a deterministic `Internal` error — never a silent
    /// `response_ok` with an empty payload, which would leave the Control Plane
    /// unable to decode the ack and force it into a default-`Applied` fallback.
    pub(in crate::data::executor) fn sync_ack_response(
        &self,
        task: &ExecutionTask,
        status: AckStatus,
        applied_seq: u64,
    ) -> Response {
        self.sync_outcome_response(task, SyncAckResult::acked(status, applied_seq))
    }

    /// Refuse a frame **permanently**, before anything of it installed.
    ///
    /// The high-water-mark advances: the same bytes will fail identically on a
    /// re-push, so holding the stream for them buys nothing. The refusal is an
    /// error response, so the Control Plane cancels the frame's record and
    /// journals the mark in a `SyncSeqAdvance` record of its own. Restart
    /// replay then restores the mark and never applies the frame.
    ///
    /// A refusal the sender *should* retry is not this: it reports an
    /// [`AckStatus::Gap`] through [`Self::sync_ack_response`] and holds the
    /// mark, which is what keeps the re-push admissible.
    pub(in crate::data::executor) fn sync_reject_response(
        &mut self,
        task: &ExecutionTask,
        violation: nodedb_types::sync::violation::ViolationType,
        prov: &SyncProvenance,
    ) -> Response {
        self.sync_commit(prov);
        let applied_seq = self.sync_hwm_value(prov.producer_id, prov.stream_id);
        self.response_error(
            task,
            ErrorCode::SyncRejected {
                violation,
                applied_seq,
                provenance: prov.clone(),
            },
        )
    }

    /// Classify a pre-mutation `ErrorCode` for a sync frame, returning
    /// [`Self::sync_reject_response`] on deterministic refusal or
    /// [`Self::response_error`] otherwise.
    pub(in crate::data::executor) fn sync_or_error_response(
        &mut self,
        task: &ExecutionTask,
        code: ErrorCode,
        field: &str,
        provenance: Option<&SyncProvenance>,
    ) -> Response {
        if let Some(prov) = provenance.filter(|p| p.producer_id != 0)
            && let Some(violation) =
                crate::sync_refusal_classify::classify_sync_refusal(&code, field)
        {
            return self.sync_reject_response(task, violation, prov);
        }
        self.response_error(task, code)
    }

    /// Convert an error [`Response`] into [`Self::sync_reject_response`] when
    /// `provenance` carries a non-zero producer and its error code classifies
    /// as a deterministic refusal; otherwise return `response` unchanged.
    pub(in crate::data::executor) fn sync_refuse_or_response(
        &mut self,
        task: &ExecutionTask,
        response: Response,
        field: &str,
        provenance: Option<&SyncProvenance>,
    ) -> Response {
        if response.status != crate::bridge::envelope::Status::Ok
            && let Some(prov) = provenance.filter(|p| p.producer_id != 0)
            && let Some(code) = response.error_code.as_deref()
            && let Some(violation) =
                crate::sync_refusal_classify::classify_sync_refusal(code, field)
        {
            return self.sync_reject_response(task, violation, prov);
        }
        response
    }

    /// Reject a malformed sync payload terminally for a non-zero producer, or
    /// return [`ErrorCode::Internal`] for local / producer-zero callers.
    pub(in crate::data::executor) fn sync_malformed_or_internal(
        &mut self,
        task: &ExecutionTask,
        detail: String,
        provenance: Option<&SyncProvenance>,
    ) -> Response {
        if let Some(prov) = provenance.filter(|p| p.producer_id != 0) {
            return self.sync_reject_response(
                task,
                nodedb_types::sync::violation::ViolationType::MalformedDelta { detail },
                prov,
            );
        }
        self.response_error(task, ErrorCode::Internal { detail })
    }

    fn sync_outcome_response(&self, task: &ExecutionTask, gate_result: SyncAckResult) -> Response {
        match zerompk::to_msgpack_vec(&gate_result) {
            Ok(bytes) => self.response_with_payload(task, bytes),
            Err(e) => self.response_error(
                task,
                ErrorCode::Internal {
                    detail: format!("sync gate: serialize ack: {e}"),
                },
            ),
        }
    }
}

#[cfg(test)]
#[path = "sync_gate_tests.rs"]
mod tests;
