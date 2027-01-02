// SPDX-License-Identifier: BUSL-1.1

//! The Calvin part of a stamped `TransactionRedo` entry's apply.
//!
//! A committed Calvin slice installs only from its vShard's data-group log.
//! Every replica applies its entries in log order, so every replica decides
//! each copy of a slice's redo alike:
//!
//! 1. At entry start, in log order, the apply claims `(epoch, position)` in
//!    the vShard's applied ledger. A claim refused because the position is
//!    applied, or another copy holds it, concludes the entry applied and
//!    installs nothing: a re-proposed copy never installs twice.
//! 2. The install runs like every committed redo's.
//! 3. When the install is durable, the ledger marks the position, the
//!    position's open chunk streams drop, and the vShard's scheduler hears
//!    `RedoApplied`. All of it happens before the entry concludes, so the
//!    ledger holds the position before the group's applied index passes
//!    the entry.
//! 4. A final refusal keeps the claim: every replica refuses the same entry,
//!    and no later copy installs. An install that is not durable releases
//!    the claim: a restart applies the entry again.
//!
//! A full inbox makes the apply wait for room. The entry holds its own
//! place in the group's lane meanwhile, as a parked write does. A vShard
//! with no running scheduler gets no event: the next scheduler seeds from
//! the ledger.
//!
//! A mirror's slice carries its source's `(epoch, position)`, which collide
//! with this cluster's own. It claims in the mirror's own ledger, and no
//! scheduler hears of it: this cluster's sequencer never ordered it.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use crate::bridge::envelope::{ErrorCode, Payload, Response, Status};
use crate::control::cluster::calvin::scheduler::{CalvinAppliedLedger, CalvinApplyEvent};
use crate::control::server::dispatch_utils::{SubmitOutcome, refusal_is_final};
use crate::control::state::SharedState;
use crate::control::wal_replication::types::CalvinRedoMeta;
use crate::types::{Lsn, RequestId};
use crate::wal::{CalvinPositionId, RedoStreamId};

/// A Calvin position this entry holds the claim on.
pub(super) struct CalvinClaim {
    at: CalvinPositionId,
    primary_write: bool,
    returning: bool,
    /// The slice answers its stored frozen `RETURNING` reply.
    frozen: bool,
    ledger: Arc<CalvinAppliedLedger>,
}

/// What a stamped redo entry's claim decided.
pub(super) enum ClaimOutcome {
    /// The entry carries no Calvin slice.
    NotCalvin,
    /// The entry installs the position.
    Claimed(CalvinClaim),
    /// The position is applied, or another copy holds it: the entry
    /// installs nothing.
    Refused,
    /// The entry names a Calvin slice but no position, so no replica can
    /// install it.
    Malformed(crate::Error),
}

/// Claim the position of an inline Calvin redo: its record's stamp.
pub(super) fn claim_inline(
    state: &SharedState,
    meta: Option<&CalvinRedoMeta>,
    stamp: Option<&crate::wal::CalvinStamp>,
) -> ClaimOutcome {
    let Some(meta) = meta else {
        return ClaimOutcome::NotCalvin;
    };
    match stamp {
        Some(stamp) => claim(
            state,
            meta,
            CalvinPositionId {
                mirror_database: stamp.mirror_database,
                vshard: stamp.vshard_id,
                epoch: stamp.epoch,
                position: stamp.position,
            },
        ),
        None => ClaimOutcome::Malformed(crate::Error::Internal {
            detail: "a Calvin redo entry carries no calvin_stamp, so it names no position".into(),
        }),
    }
}

/// Claim the position of a chunked Calvin redo: its stream's.
pub(super) fn claim_chunked(
    state: &SharedState,
    meta: Option<&CalvinRedoMeta>,
    stream: &RedoStreamId,
) -> ClaimOutcome {
    let Some(meta) = meta else {
        return ClaimOutcome::NotCalvin;
    };
    match stream.calvin_position() {
        Some(at) => claim(state, meta, at),
        None => ClaimOutcome::Malformed(crate::Error::Internal {
            detail: format!("a Calvin redo entry names the session stream {stream:?}"),
        }),
    }
}

fn claim(state: &SharedState, meta: &CalvinRedoMeta, at: CalvinPositionId) -> ClaimOutcome {
    let CalvinPositionId {
        mirror_database,
        vshard: vshard_id,
        epoch,
        position,
    } = at;
    let ledger = match mirror_database {
        None => state.calvin.applied.get_or_create(vshard_id),
        Some(database) => state
            .calvin
            .applied
            .get_or_create_mirror(database, vshard_id),
    };
    match ledger.claim(epoch, position) {
        Ok(()) => ClaimOutcome::Claimed(CalvinClaim {
            at,
            primary_write: meta.primary_write,
            returning: meta.returning,
            frozen: matches!(
                meta.reply,
                nodedb_physical::physical_plan::CalvinReplySpec::Frozen
            ),
            ledger,
        }),
        Err(refusal) => {
            state
                .calvin
                .counters
                .redo_copies_skipped
                .fetch_add(1, Ordering::Relaxed);
            tracing::debug!(
                vshard_id,
                epoch,
                position,
                ?refusal,
                "calvin redo: a copy of an applied or claimed position installs nothing"
            );
            ClaimOutcome::Refused
        }
    }
}

impl CalvinClaim {
    /// Conclude the claim from the install's outcome, and return what the
    /// vShard's scheduler hears.
    pub(super) fn settle(
        &self,
        state: &SharedState,
        submitted: &crate::Result<SubmitOutcome>,
    ) -> CalvinApplyEvent {
        match submitted {
            Ok(outcome) if outcome.response.status == Status::Ok => {
                self.applied(state, outcome.response.clone())
            }
            Ok(outcome)
                if outcome
                    .response
                    .error_code
                    .as_deref()
                    .is_some_and(refusal_is_final) =>
            {
                CalvinApplyEvent::RedoRefused {
                    error: format!("{:?}", outcome.response.error_code.as_deref()),
                }
            }
            Ok(outcome) => self.not_applied(format!(
                "the install answered {:?} with {:?}",
                outcome.response.status,
                outcome.response.error_code.as_deref()
            )),
            Err(error) => self.not_applied(error.to_string()),
        }
    }

    /// The entry's collection is gone on this replica: nothing installs,
    /// and the position is done.
    pub(super) fn superseded(&self, state: &SharedState) -> CalvinApplyEvent {
        let reply = Response {
            request_id: RequestId::new(0),
            status: Status::Error,
            attempt: 1,
            partial: false,
            payload: Payload::empty(),
            watermark_lsn: Lsn::ZERO,
            error_code: Some(Box::new(ErrorCode::NotFound)),
            stage_vote: None,
            read_vshards: crate::types::ReadShards::new(),
            write_set: Vec::new(),
            read_surrogates: None,
        };
        self.applied(state, reply)
    }

    /// The install did not run, or did not become durable.
    pub(super) fn not_applied(&self, error: String) -> CalvinApplyEvent {
        self.ledger.release_claim(self.at.epoch, self.at.position);
        CalvinApplyEvent::RedoNotApplied { error }
    }

    fn applied(&self, state: &SharedState, reply: Response) -> CalvinApplyEvent {
        // Read before the ledger marks the position: a finished txn's
        // frozen reply goes once the ledger holds it.
        let reply = super::calvin_answer::contract_answer(
            state,
            super::calvin_answer::AnsweredSlice {
                at: self.at,
                returning: self.returning,
                frozen: self.frozen,
            },
            reply,
        );
        self.ledger.mark_applied(self.at.epoch, self.at.position);
        state.redo_chunks.drop_calvin_position(self.at);
        // The slice's stamped redo installed on this node.
        state
            .calvin
            .counters
            .redo_installs
            .fetch_add(1, Ordering::Relaxed);
        CalvinApplyEvent::RedoApplied {
            reply,
            primary_write: self.primary_write,
            returning: self.returning,
        }
    }

    /// Hand `event` to the vShard's scheduler, waiting for room in its
    /// inbox. A vShard with no running scheduler takes nothing, and no
    /// scheduler ordered a mirror's slice.
    pub(super) async fn report(&self, state: &SharedState, event: CalvinApplyEvent) {
        if self.at.mirror_database.is_some() {
            return;
        }
        let Some(inbox) = state.calvin.inboxes.get(self.at.vshard) else {
            return;
        };
        inbox.push(self.at.epoch, self.at.position, event).await;
    }

    /// Hand an install's `event` to the vShard's scheduler. `collections`
    /// are the slice's collections.
    ///
    /// With fail points, the gate `calvin::before_redo_applied_push::<c>` on
    /// one of them withholds a `RedoApplied`. The entry concludes, and its
    /// own task pushes the event once the gate releases. Until then the
    /// leader sees its group apply past the redo with no install heard, and
    /// proposes the redo again.
    pub(super) async fn report_install(
        &self,
        state: &SharedState,
        event: CalvinApplyEvent,
        collections: &[String],
    ) {
        #[cfg(feature = "failpoints")]
        let Some(event) = self.withhold_applied(state, event, collections) else {
            return;
        };
        #[cfg(not(feature = "failpoints"))]
        let _ = collections;
        self.report(state, event).await;
    }

    /// Hand a held `RedoApplied` to a task that pushes it once its gate
    /// releases. Returns any other event, or one no gate holds.
    #[cfg(feature = "failpoints")]
    fn withhold_applied(
        &self,
        state: &SharedState,
        event: CalvinApplyEvent,
        collections: &[String],
    ) -> Option<CalvinApplyEvent> {
        if !matches!(event, CalvinApplyEvent::RedoApplied { .. })
            || self.at.mirror_database.is_some()
        {
            return Some(event);
        }
        let Some(gate) =
            crate::control::fail_gate::holds_redo_applied_push(state.node_id, collections)
        else {
            return Some(event);
        };
        let Some(inbox) = state.calvin.inboxes.get(self.at.vshard) else {
            return Some(event);
        };
        let (epoch, position) = (self.at.epoch, self.at.position);
        let fail_scope = crate::fail_point::FailScope::Node(state.node_id);
        tracing::info!(
            vshard_id = self.at.vshard,
            epoch,
            position,
            gate = %gate,
            "calvin: RedoApplied withheld at a fail point"
        );
        tokio::spawn(async move {
            crate::control::fail_gate::released(fail_scope, &gate).await;
            inbox.push(epoch, position, event).await;
        });
        None
    }
}

#[cfg(test)]
#[path = "calvin_redo_tests.rs"]
mod tests;
