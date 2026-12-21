// SPDX-License-Identifier: BUSL-1.1

//! Decode a committed `ReplicatedWrite::TransactionRedo` entry back into the
//! payload every replica applies, or into the stream a chunked body names.
//!
//! The apply loop intercepts these entries before the generic decode: the
//! apply stamps the redo with the entry's Raft coordinates, which the generic
//! `from_replicated_entry` result has no place for.

use nodedb_physical::physical_plan::RedoOrigin;
use nodedb_types::Surrogate;

use super::super::transaction_redo::TransactionRedoPayload;
use super::super::types::{
    CalvinRedoMeta, RedoBody, RedoContent, ReplicatedEventSource, ReplicatedWrite,
};
use crate::control::surrogate::CarriedIdentity;
use crate::wal::{RedoStreamId, RedoStreamKeys};

/// A decoded `TransactionRedo` entry.
#[derive(Debug, Clone)]
pub enum DecodedTransactionRedo {
    /// The entry carries the whole payload.
    Inline(Box<TransactionRedoPayload>),
    /// The entry names the stream whose chunks carry the content.
    Chunked(Box<ChunkedRedo>),
}

/// The final entry of a chunked redo: its stream and the fields the entry
/// itself carries.
#[derive(Debug, Clone)]
pub struct ChunkedRedo {
    pub stream: RedoStreamId,
    /// How many chunks the stream holds.
    pub count: u32,
    /// How many bytes the chunks hold in all.
    pub len: u64,
    /// What the content touches beside `collections`, as the proposer
    /// declared it.
    keys: RedoStreamKeys,
    collections: Vec<String>,
    event_source: ReplicatedEventSource,
    origin: RedoOrigin,
    calvin: Option<CalvinRedoMeta>,
    snapshot_ordinal: Option<i64>,
}

impl ChunkedRedo {
    /// The payload of the stream's marker `redo`: a record whose only
    /// sub-record names the stream, so the content stays in the chunk
    /// records. Every replica bound the content's identities before it, and
    /// the install reads the sum targets and reads from the content.
    pub fn marker_payload(&self, redo: crate::wal::RedoRecord) -> TransactionRedoPayload {
        TransactionRedoPayload {
            redo,
            collections: self.collections.clone(),
            incarnation_names: Vec::new(),
            sum_targets: Vec::new(),
            identities: Vec::new(),
            event_source: self.event_source.into(),
            origin: self.origin,
            calvin: self.calvin.clone(),
            reads: Vec::new(),
            snapshot_ordinal: self.snapshot_ordinal,
            adds_storage: false,
            // The install reads the pins from the content header.
            pins: Default::default(),
        }
    }

    /// Every collection the transaction wrote.
    pub fn collections(&self) -> &[String] {
        &self.collections
    }

    /// What the content touches beside the collections it wrote.
    pub fn keys(&self) -> &RedoStreamKeys {
        &self.keys
    }

    /// The Calvin meta of a committed Calvin slice's redo.
    pub fn calvin(&self) -> Option<&CalvinRedoMeta> {
        self.calvin.as_ref()
    }
}

fn payload_of(
    content: RedoContent,
    collections: &[String],
    event_source: ReplicatedEventSource,
    origin: RedoOrigin,
    calvin: Option<CalvinRedoMeta>,
    snapshot_ordinal: Option<i64>,
) -> TransactionRedoPayload {
    TransactionRedoPayload {
        redo: content.redo,
        collections: collections.to_vec(),
        // The entry carries the stamped incarnations: the apply reads those.
        incarnation_names: Vec::new(),
        sum_targets: content.sum_targets,
        identities: content
            .identities
            .into_iter()
            .map(|identity| CarriedIdentity {
                collection: identity.collection,
                pk_bytes: identity.pk_bytes,
                surrogate: Surrogate::new(identity.surrogate),
            })
            .collect(),
        event_source: event_source.into(),
        origin,
        calvin,
        reads: content.reads,
        snapshot_ordinal,
        adds_storage: false,
        pins: content.pins,
    }
}

/// What `write` carries, or an error when `write` is another variant.
pub fn decode_transaction_redo(write: &ReplicatedWrite) -> crate::Result<DecodedTransactionRedo> {
    let ReplicatedWrite::TransactionRedo {
        body,
        collections,
        event_source,
        origin,
        calvin,
        snapshot_ordinal,
        adds_storage: _,
    } = write
    else {
        return Err(crate::Error::Internal {
            detail: "transaction redo decode called with a different ReplicatedWrite variant"
                .into(),
        });
    };
    Ok(match body {
        RedoBody::Inline(content) => DecodedTransactionRedo::Inline(Box::new(payload_of(
            (**content).clone(),
            collections,
            *event_source,
            *origin,
            calvin.clone(),
            *snapshot_ordinal,
        ))),
        RedoBody::Chunked {
            stream,
            count,
            len,
            keys,
        } => DecodedTransactionRedo::Chunked(Box::new(ChunkedRedo {
            stream: *stream,
            count: *count,
            len: *len,
            keys: keys.clone(),
            collections: collections.clone(),
            event_source: *event_source,
            origin: *origin,
            calvin: calvin.clone(),
            snapshot_ordinal: *snapshot_ordinal,
        })),
    })
}

#[cfg(test)]
#[path = "transaction_redo_tests.rs"]
mod tests;
