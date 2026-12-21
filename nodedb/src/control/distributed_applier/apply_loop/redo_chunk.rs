// SPDX-License-Identifier: BUSL-1.1

//! Apply path for the entries of a chunked redo stream: a `RedoChunk`, a
//! `RedoAbandon`, and the final `TransactionRedo` entry that names the
//! stream.
//!
//! Every replica decides each of them from the log alone (see
//! `wal_replication::transaction_redo::chunks`). A chunk and an abandon
//! apply with nothing else of their group in flight, so the stream a later
//! entry reads is the one every earlier entry left. A refusal applied
//! nothing on any replica, so it advances the durable prefix like a success.
//!
//! A group whose replica here owes a snapshot install is the exception (see
//! `chunks::owed`). This node dropped streams of it that the other replicas
//! still hold. A refusal there can be this replica's alone: the entry's body
//! is missing here. It holds the group's lane until the snapshot installs.

use crate::control::array_sync::raft_apply::AppliedPosition;
use crate::control::distributed_applier::propose_tracker::{AppliedWrite, ProposeTracker};
use crate::control::wal_replication::decode::ChunkedRedo;
use crate::control::wal_replication::transaction_redo::RedoTarget;
use crate::control::wal_replication::transaction_redo::StreamedFinal;
use crate::control::wal_replication::transaction_redo::chunks::{ChunkApply, RedoChunkError};
use crate::control::wal_replication::{ReplicatedEntry, ReplicatedWrite};
use crate::types::{DatabaseId, TenantId, VShardId};
use crate::wal::RedoStreamId;
use crate::wal::manager::RedoChunkPlacement;

use super::calvin_redo::{ClaimOutcome, claim_chunked};
use super::context::{ApplyContext, FinishedApply};
use super::proposal_gate::{EntryOutcome, HoldReason, ledger_outcome};
use super::start::Prepared;
use super::transaction_redo::{
    FinalEntry, RedoApply, RedoApplyContent, conclude_held, conclude_held_claimed,
    conclude_installed_copy, enqueue_payload, report_then_conclude,
};

/// Prepare a committed `RedoChunk` or `RedoAbandon` entry of term `term`.
pub(super) fn prepare_stream_entry<'a>(
    ctx: ApplyContext<'a>,
    pos: AppliedPosition,
    term: u64,
    entry: ReplicatedEntry,
) -> Prepared<'a> {
    let placement = RedoChunkPlacement {
        tenant_id: TenantId::new(entry.tenant_id),
        vshard_id: VShardId::new(entry.vshard_id),
        database_id: DatabaseId::new(entry.database_id),
    };
    let mirror_database = entry.mirror_database();
    match entry.write {
        ReplicatedWrite::RedoChunk {
            stream,
            index,
            len,
            bytes,
        } => {
            let stream = stream.in_mirror(mirror_database);
            let chunk = ChunkApply {
                group_id: pos.group_id,
                term,
                apply_key: pos.applied_key,
                placement,
                stream,
                index,
                len,
                bytes,
            };
            Prepared::Exclusive(Box::pin(async move {
                #[cfg(feature = "failpoints")]
                crate::control::fail_gate::before_chunk_apply(ctx.state.node_id, index).await;
                let applied = ctx.state.redo_chunks.apply_chunk(chunk).await;
                // The chunk's records are durable here, its entry not yet
                // concluded.
                crate::fail_point!(
                    crate::fail_point::FailScope::Node(ctx.state.node_id),
                    "redo_chunk::after_chunk_durable"
                );
                finished(ctx, pos, stream, applied)
            }))
        }
        ReplicatedWrite::RedoAbandon { stream } => Prepared::Exclusive(Box::pin(async move {
            let stream = stream.in_mirror(mirror_database);
            let abandoned = ctx
                .state
                .redo_chunks
                .abandon(stream, pos.applied_key, placement)
                .await;
            finished(ctx, pos, stream, abandoned)
        })),
        other => conclude_held(
            ctx,
            pos,
            HoldReason::Malformed,
            crate::Error::Internal {
                detail: format!("redo stream apply called with another write: {other:?}"),
            },
            None,
        ),
    }
}

/// Resolve a chunk or abandon entry of `stream`'s waiter and conclude it.
fn finished(
    ctx: ApplyContext<'_>,
    pos: AppliedPosition,
    stream: RedoStreamId,
    applied: Result<(), RedoChunkError>,
) -> FinishedApply {
    let outcome = match applied {
        Err(refusal)
            if refusal.is_refusal() && ctx.state.redo_chunks.owes_snapshot(pos.group_id) =>
        {
            let error = stream_lost_here(pos, stream, LostEntry::Chunk, &refusal);
            held(ctx.tracker, pos, error)
        }
        applied => concluded(ctx.tracker, pos, applied),
    };
    FinishedApply {
        group_id: pos.group_id,
        log_index: pos.log_index,
        outcome,
    }
}

/// Conclude a chunk or abandon entry by its stream's verdict: a success or
/// a refusal passes the entry, a storage error holds it.
fn concluded(
    tracker: &ProposeTracker,
    pos: AppliedPosition,
    applied: Result<(), RedoChunkError>,
) -> EntryOutcome {
    let durable = applied
        .as_ref()
        .err()
        .is_none_or(RedoChunkError::is_refusal);
    let result = applied
        .map(|()| AppliedWrite::new(Vec::new()))
        .map_err(crate::Error::from);
    let outcome = EntryOutcome::Applied {
        durable,
        result: Some(ledger_outcome(&result)),
    };
    tracker.complete(pos.group_id, pos.log_index, pos.applied_key, result);
    outcome
}

/// Hold a chunk entry whose stream this replica dropped: the other
/// replicas decide it from a stream it lacks. No ledger outcome records it,
/// so a re-delivery applies it again.
fn held(tracker: &ProposeTracker, pos: AppliedPosition, error: crate::Error) -> EntryOutcome {
    tracker.complete(pos.group_id, pos.log_index, pos.applied_key, Err(error));
    EntryOutcome::Held {
        reason: HoldReason::BodyMissing,
    }
}

/// Which entry of a stream refused in a group that owes a snapshot.
#[derive(Debug, Clone, Copy)]
enum LostEntry {
    Chunk,
    Final,
}

impl LostEntry {
    fn as_str(self) -> &'static str {
        match self {
            Self::Chunk => "chunk",
            Self::Final => "final",
        }
    }
}

/// Report a refusal of `stream`'s `entry` at `pos` on a replica that owes
/// its group a snapshot install. Returns the error the entry's waiter gets.
fn stream_lost_here(
    pos: AppliedPosition,
    stream: RedoStreamId,
    entry: LostEntry,
    refusal: &RedoChunkError,
) -> crate::Error {
    tracing::error!(
        group_id = pos.group_id,
        log_index = pos.log_index,
        ?stream,
        entry = entry.as_str(),
        %refusal,
        "redo stream: this replica dropped streams of the group when it left it; the entry \
         holds until a snapshot of the group installs"
    );
    crate::diag::redo_stream_lost_here(
        pos.group_id,
        pos.log_index,
        stream,
        entry.as_str(),
        refusal,
    );
    crate::Error::Internal {
        detail: format!(
            "group {}: entry {} of redo stream {stream:?} is held on this replica until a \
             snapshot of the group installs: {refusal}",
            pos.group_id, pos.log_index
        ),
    }
}

/// Prepare the final entry of a chunked redo: take its stream and apply its
/// marker, whose only sub-record names the stream's chunk records. The
/// stream's bytes stay in the WAL. A stream that is gone or that holds other
/// chunks than the entry names refuses the entry. In a group whose replica
/// here owes a snapshot install, it holds the entry instead.
pub(super) fn prepare_chunked_final<'a>(
    ctx: ApplyContext<'a>,
    pos: AppliedPosition,
    target: RedoTarget,
    mut chunked: ChunkedRedo,
    entry: FinalEntry,
) -> Prepared<'a> {
    let FinalEntry {
        incarnations,
        mirror_database,
    } = entry;
    chunked.stream = chunked.stream.in_mirror(mirror_database);
    let claim = claim_chunked(ctx.state, chunked.calvin(), &chunked.stream);
    let taken = ctx.state.redo_chunks.take_for_final(&chunked.stream);
    let calvin = match claim {
        ClaimOutcome::NotCalvin => None,
        ClaimOutcome::Claimed(claim) => Some(claim),
        // Another copy of the position installed, or installs now: this
        // copy's stream drops.
        ClaimOutcome::Refused => return conclude_installed_copy(ctx, pos, taken),
        ClaimOutcome::Malformed(error) => {
            return conclude_held(ctx, pos, HoldReason::Malformed, error, taken);
        }
    };
    // Every chunk is durable and the final entry committed; nothing of the
    // final entry applied yet.
    crate::fail_point!(
        crate::fail_point::FailScope::Node(ctx.state.node_id),
        "redo_chunk::before_final_install"
    );
    let referenced = match &taken {
        Some(open) => open.stream_ref(chunked.count, chunked.len),
        None => Err(RedoChunkError::NotOpen {
            stream: chunked.stream,
        }),
    };
    let reference = match referenced {
        Ok(reference) => reference,
        Err(refusal) if ctx.state.redo_chunks.owes_snapshot(pos.group_id) => {
            let error = stream_lost_here(pos, chunked.stream, LostEntry::Final, &refusal);
            let reason = HoldReason::BodyMissing;
            return match calvin {
                Some(claim) => conclude_held_claimed(ctx, pos, reason, error, taken, claim),
                None => conclude_held(ctx, pos, reason, error, taken),
            };
        }
        Err(refusal) => {
            // Every replica refuses the final entry alike. The claim stays,
            // and the scheduler hears the refusal once the entry starts.
            let result = Err(crate::Error::from(refusal));
            let outcome = EntryOutcome::Applied {
                durable: true,
                result: Some(ledger_outcome(&result)),
            };
            ctx.tracker
                .complete(pos.group_id, pos.log_index, pos.applied_key, result);
            return match calvin {
                Some(claim) => {
                    let event =
                        crate::control::cluster::calvin::scheduler::CalvinApplyEvent::RedoRefused {
                            error: "the final entry's chunk stream does not hold the chunks it \
                                    names"
                                .into(),
                        };
                    report_then_conclude(ctx, pos, claim, event, outcome)
                }
                None => Prepared::Concluded(outcome),
            };
        }
    };
    Prepared::Enqueue(enqueue_payload(
        ctx,
        pos,
        target,
        RedoApply {
            content: RedoApplyContent::Streamed(Box::new(StreamedFinal {
                chunked,
                reference,
                mirror_database,
            })),
            incarnations,
            stream: taken,
            calvin,
        },
    ))
}

#[cfg(test)]
#[path = "redo_chunk_tests.rs"]
mod tests;
