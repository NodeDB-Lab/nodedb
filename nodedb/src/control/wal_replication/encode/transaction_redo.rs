// SPDX-License-Identifier: BUSL-1.1

//! Encode a committed transaction's redo as `ReplicatedWrite::TransactionRedo`
//! entries for its vShard's data-group log.
//!
//! A redo is not built from a `PhysicalPlan`, so it has no arm in
//! `to_replicated_entry`: the commit that resolved it encodes it here. A redo
//! whose entry passes the redo entry limit travels as `RedoChunk` entries of
//! one stream, then a final entry whose body names the stream.

use super::super::transaction_redo::TransactionRedoPayload;
use super::super::types::{
    CollectionIncarnation, RedoBody, RedoContent, RedoContentView, ReplicatedEntry,
    ReplicatedEventSource, ReplicatedIdentity, ReplicatedWrite,
};
use crate::control::surrogate::CarriedIdentity;
use crate::types::{DatabaseId, TenantId, VShardId};
use crate::wal::{RedoStreamId, RedoStreamKeys, StreamKeysWalk};

/// Room a chunk entry keeps for its envelope beside the chunk bytes: the
/// routing fields, the stream header, and the stamps the proposer adds.
pub const CHUNK_ENTRY_ENVELOPE_BYTES: usize = 4 * 1024;

/// Room an inline entry keeps for its fixed fields and the stamps the
/// proposer adds after the size check: the commit HLC and the metadata floor.
const ENTRY_STAMP_BYTES: usize = 1024;

/// Room each named collection's incarnation and wire framing take, beside
/// its name.
const COLLECTION_ENTRY_BYTES: usize = 64;

/// Where a committed redo's entries go.
#[derive(Debug, Clone, Copy)]
pub struct RedoEntryTarget {
    pub tenant_id: TenantId,
    pub database_id: DatabaseId,
    pub vshard_id: VShardId,
}

/// How one committed redo travels through its vShard's data-group log.
pub enum RedoProposal {
    /// One entry carries the whole redo.
    Inline(ReplicatedEntry),
    /// `chunks` carry the redo in order, then `last` names their stream.
    Chunked {
        stream: RedoStreamId,
        chunks: Vec<ReplicatedEntry>,
        last: ReplicatedEntry,
    },
}

/// The content of `payload`: the part a chunked redo splits.
fn content_of(payload: &TransactionRedoPayload) -> RedoContent {
    RedoContent {
        redo: payload.redo.clone(),
        sum_targets: payload.sum_targets.clone(),
        identities: payload.identities.iter().map(replicated_identity).collect(),
        reads: payload.reads.clone(),
        pins: payload.pins.clone(),
    }
}

/// The identity every replica binds, as a redo entry carries it.
fn replicated_identity(identity: &CarriedIdentity) -> ReplicatedIdentity {
    ReplicatedIdentity {
        collection: identity.collection.clone(),
        pk_bytes: identity.pk_bytes.clone(),
        surrogate: identity.surrogate.as_u32(),
    }
}

/// The content of `payload` as a framer reads it, by reference.
fn view_of(
    payload: &TransactionRedoPayload,
) -> RedoContentView<'_, impl Iterator<Item = ReplicatedIdentity> + '_> {
    RedoContentView {
        redo: &payload.redo,
        sum_targets: &payload.sum_targets,
        identities: payload.identities.iter().map(replicated_identity),
        reads: &payload.reads,
        pins: &payload.pins,
    }
}

/// The `TransactionRedo` entry of `payload` with `body`.
fn redo_entry(
    target: RedoEntryTarget,
    payload: &TransactionRedoPayload,
    body: RedoBody,
) -> ReplicatedEntry {
    ReplicatedEntry::new(
        target.tenant_id.as_u64(),
        target.database_id.as_u64(),
        target.vshard_id.as_u32(),
        ReplicatedWrite::TransactionRedo {
            body,
            collections: payload.collections.clone(),
            event_source: ReplicatedEventSource::from(payload.event_source),
            origin: payload.origin,
            calvin: payload.calvin.clone(),
            snapshot_ordinal: payload.snapshot_ordinal,
            adds_storage: payload.adds_storage,
        },
    )
    .with_event_source(payload.event_source)
    .naming_kinds(payload.incarnation_names.iter().cloned())
}

/// The one Raft entry that carries `payload` to every replica of `vshard_id`.
pub fn transaction_redo_entry(
    tenant_id: TenantId,
    database_id: DatabaseId,
    vshard_id: VShardId,
    payload: &TransactionRedoPayload,
) -> ReplicatedEntry {
    redo_entry(
        RedoEntryTarget {
            tenant_id,
            database_id,
            vshard_id,
        },
        payload,
        RedoBody::Inline(Box::new(content_of(payload))),
    )
}

/// The entries of a session COMMIT's redo. The redo travels inline when its
/// entry fits `max_entry_bytes`, else chunked under a stream the final
/// entry's idempotency key names.
pub fn session_redo_proposal(
    target: RedoEntryTarget,
    payload: &TransactionRedoPayload,
    max_entry_bytes: usize,
) -> crate::Result<RedoProposal> {
    redo_proposal(target, payload, max_entry_bytes, |last| {
        RedoStreamId::Session {
            vshard: target.vshard_id.as_u32(),
            idempotency_key: last.idempotency_key,
        }
    })
}

/// What the leader stamps on a committed Calvin slice's final entry. Every
/// re-proposal of the slice carries the same stamps.
#[derive(Debug, Clone)]
pub struct CalvinEntryStamps {
    /// The slice's commit HLC: every replica records it on the tenant's
    /// write mark.
    pub write_hlc: u64,
    /// The RESTORE that re-issued the slice, `0` for any other.
    pub restore_id: u64,
    /// The metadata index the coordinator planned the transaction against.
    pub metadata_floor: u64,
    /// The incarnation the coordinator planned against for each collection
    /// the slice writes.
    pub incarnations: Vec<CollectionIncarnation>,
}

/// `last`, the final entry of a committed Calvin slice's redo, with the
/// leader's stamps.
pub fn stamp_calvin_final(
    mut last: ReplicatedEntry,
    stamps: &CalvinEntryStamps,
) -> ReplicatedEntry {
    last.write_hlc = stamps.write_hlc;
    last.restore_id = stamps.restore_id;
    last.metadata_floor = stamps.metadata_floor;
    last.incarnations = stamps.incarnations.clone();
    last
}

/// The entries of a committed Calvin slice's redo, for one proposal
/// attempt. The redo travels inline when its entry fits `max_entry_bytes`,
/// else chunked under `stream`.
pub fn calvin_redo_proposal(
    target: RedoEntryTarget,
    payload: &TransactionRedoPayload,
    stamps: &CalvinEntryStamps,
    stream: RedoStreamId,
    max_entry_bytes: usize,
) -> crate::Result<RedoProposal> {
    let proposal = redo_proposal(target, payload, max_entry_bytes, |_| stream)?;
    let stamp = |last: ReplicatedEntry| stamp_calvin_final(last, stamps);
    Ok(match proposal {
        RedoProposal::Inline(last) => RedoProposal::Inline(stamp(last)),
        RedoProposal::Chunked {
            stream,
            chunks,
            last,
        } => RedoProposal::Chunked {
            stream,
            chunks,
            last: stamp(last),
        },
    })
}

/// The entries of `payload`: inline when its entry fits `max_entry_bytes`,
/// else chunks under the stream `stream_of` names for the final entry.
fn redo_proposal(
    target: RedoEntryTarget,
    payload: &TransactionRedoPayload,
    max_entry_bytes: usize,
    stream_of: impl FnOnce(&ReplicatedEntry) -> RedoStreamId,
) -> crate::Result<RedoProposal> {
    // The framer reads the payload by reference. Only a redo that fits one
    // entry is copied, into that entry.
    let bytes = view_of(payload).to_framed()?;
    if fits_inline(payload, bytes.len() as u64, max_entry_bytes) {
        return Ok(RedoProposal::Inline(redo_entry(
            target,
            payload,
            RedoBody::Inline(Box::new(content_of(payload))),
        )));
    }
    let count = chunk_count(bytes.len() as u64, max_entry_bytes)?;
    let mut last = chunked_final_entry(target, payload, count, bytes.len() as u64, stream_of);
    declare_final_keys(
        &mut last,
        StreamKeysWalk::of_frames(&bytes)?,
        max_entry_bytes,
    )?;
    let stream = final_entry_stream(&last)?;
    let room = chunk_room(max_entry_bytes)?;
    let len = bytes.len() as u64;
    let chunks = (0u32..)
        .zip(bytes.chunks(room))
        .map(|(index, part)| {
            chunk_entry(
                target,
                RedoChunkSlot { stream, index, len },
                part.to_vec(),
                payload.event_source,
            )
        })
        .collect();
    Ok(RedoProposal::Chunked {
        stream,
        chunks,
        last,
    })
}

/// Whether a redo whose framed content holds `content_len` bytes travels
/// inline in one entry of at most `max_entry_bytes`.
pub fn fits_inline(
    payload: &TransactionRedoPayload,
    content_len: u64,
    max_entry_bytes: usize,
) -> bool {
    // The entry around the content: the collections the write names, the
    // names it carries with their incarnations, and the fixed fields.
    let named_bytes = payload
        .collections
        .iter()
        .map(String::len)
        .chain(payload.incarnation_names.iter().map(|(name, _)| name.len()))
        .sum::<usize>();
    let named_count = payload
        .collections
        .len()
        .max(payload.incarnation_names.len());
    let envelope = named_bytes
        .saturating_add(named_count.saturating_mul(COLLECTION_ENTRY_BYTES))
        .saturating_add(ENTRY_STAMP_BYTES);
    content_len.saturating_add(envelope as u64) <= max_entry_bytes as u64
}

/// The header frames of `payload`: the first bytes of its framed content,
/// ahead of the resolved lists.
pub fn redo_header_frames(payload: &TransactionRedoPayload) -> crate::Result<Vec<u8>> {
    let mut out = Vec::new();
    view_of(payload).push_header_frames(&mut out)?;
    Ok(out)
}

/// The final entry of a chunked redo of `count` chunks and `len` bytes,
/// under the stream `stream_of` names for it. It declares no key until
/// [`declare_final_keys`] declares the keys of the walked content.
pub fn chunked_final_entry(
    target: RedoEntryTarget,
    payload: &TransactionRedoPayload,
    count: u32,
    len: u64,
    stream_of: impl FnOnce(&ReplicatedEntry) -> RedoStreamId,
) -> ReplicatedEntry {
    // The stream can name the final entry's own idempotency key, so the
    // entry exists before its body names the stream.
    let mut last = redo_entry(
        target,
        payload,
        RedoBody::Chunked {
            stream: RedoStreamId::Session {
                vshard: target.vshard_id.as_u32(),
                idempotency_key: 0,
            },
            count,
            len,
            keys: RedoStreamKeys::default(),
        },
    );
    let named = stream_of(&last);
    if let ReplicatedWrite::TransactionRedo {
        body: RedoBody::Chunked { stream, .. },
        ..
    } = &mut last.write
    {
        *stream = named;
    }
    last
}

/// The stream the body of `last` names.
pub fn final_entry_stream(last: &ReplicatedEntry) -> crate::Result<RedoStreamId> {
    match &last.write {
        ReplicatedWrite::TransactionRedo {
            body: RedoBody::Chunked { stream, .. },
            ..
        } => Ok(*stream),
        other => Err(crate::Error::Internal {
            detail: format!("a chunked redo's final entry carries {other:?}, not a chunked body"),
        }),
    }
}

/// Declare `walked`, the keys of the whole content, on `last`, the final
/// entry of a chunked redo whose entries hold at most `max_entry_bytes`.
///
/// The keys get the room the entry leaves beside its other fields and the
/// stamps the proposer adds. Keys past that room are not declared: the
/// entry declares [`RedoStreamKeys::Unbounded`], and the marker waits as a
/// core task.
pub fn declare_final_keys(
    last: &mut ReplicatedEntry,
    walked: RedoStreamKeys,
    max_entry_bytes: usize,
) -> crate::Result<()> {
    set_final_keys(last, walked)?;
    let declared_bytes = last.encode()?.len().saturating_add(ENTRY_STAMP_BYTES);
    if declared_bytes > max_entry_bytes {
        set_final_keys(last, RedoStreamKeys::Unbounded)?;
    }
    Ok(())
}

/// Replace the keys the chunked body of `last` declares with `declared`.
fn set_final_keys(last: &mut ReplicatedEntry, declared: RedoStreamKeys) -> crate::Result<()> {
    match &mut last.write {
        ReplicatedWrite::TransactionRedo {
            body: RedoBody::Chunked { keys, .. },
            ..
        } => {
            *keys = declared;
            Ok(())
        }
        other => Err(crate::Error::Internal {
            detail: format!(
                "the keys of a chunked redo go on its final entry, which carries {other:?}, not \
                 a chunked body"
            ),
        }),
    }
}

/// Bytes a chunk entry of `max_entry_bytes` carries beside its envelope.
pub fn chunk_room(max_entry_bytes: usize) -> crate::Result<usize> {
    max_entry_bytes
        .checked_sub(CHUNK_ENTRY_ENVELOPE_BYTES)
        .filter(|room| *room > 0)
        .ok_or_else(|| crate::Error::Config {
            detail: format!(
                "tuning.calvin.max_redo_entry_bytes {max_entry_bytes} leaves no room for a \
                 redo chunk beside its {CHUNK_ENTRY_ENVELOPE_BYTES}-byte envelope"
            ),
        })
}

/// How many chunk entries of `max_entry_bytes` carry `len` bytes: every
/// chunk but the last is full.
pub fn chunk_count(len: u64, max_entry_bytes: usize) -> crate::Result<u32> {
    let room = chunk_room(max_entry_bytes)? as u64;
    u32::try_from(len.div_ceil(room)).map_err(|_| crate::Error::Internal {
        detail: format!(
            "a redo of {len} bytes splits into more than {} chunks",
            u32::MAX
        ),
    })
}

/// Whether `carried` more bytes push a stream past its declared `len`.
pub fn chunks_overrun(proposed: u64, carried: u64, len: u64) -> bool {
    proposed.saturating_add(carried) > len
}

/// Whether a stream proposed exactly its declared `len` bytes in its
/// declared `count` of chunks.
pub fn chunks_complete(proposed: u64, next_index: u32, len: u64, count: u32) -> bool {
    proposed == len && next_index == count
}

/// Where one chunk sits in its stream.
#[derive(Debug, Clone, Copy)]
pub struct RedoChunkSlot {
    pub stream: RedoStreamId,
    pub index: u32,
    /// The byte length of the whole stream.
    pub len: u64,
}

/// The `RedoChunk` entry that carries `bytes` at `slot`.
pub fn chunk_entry(
    target: RedoEntryTarget,
    slot: RedoChunkSlot,
    bytes: Vec<u8>,
    event_source: crate::event::EventSource,
) -> ReplicatedEntry {
    ReplicatedEntry::new(
        target.tenant_id.as_u64(),
        target.database_id.as_u64(),
        target.vshard_id.as_u32(),
        ReplicatedWrite::RedoChunk {
            stream: slot.stream,
            index: slot.index,
            len: slot.len,
            bytes,
        },
    )
    .with_event_source(event_source)
}

/// The entry that drops `stream` on every replica.
pub fn redo_abandon_entry(target: RedoEntryTarget, stream: RedoStreamId) -> ReplicatedEntry {
    ReplicatedEntry::new(
        target.tenant_id.as_u64(),
        target.database_id.as_u64(),
        target.vshard_id.as_u32(),
        ReplicatedWrite::RedoAbandon { stream },
    )
}

#[cfg(test)]
#[path = "transaction_redo_tests.rs"]
mod tests;
