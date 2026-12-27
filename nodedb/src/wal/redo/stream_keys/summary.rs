// SPDX-License-Identifier: BUSL-1.1

//! The keys a stream marker declares: the state its content touches beside
//! the collections its plan names.
//!
//! The proposer walks the content as it frames it (see [`super::walk`]). The
//! final entry of a chunked redo carries the keys, and every replica puts
//! them on the marker's stream reference. So the marker's plan and its WAL
//! record hold them. A waiting marker's install fence footprint and its
//! install's first fence both read them. Keys that pass the room the final
//! entry leaves them are not declared: the marker then waits as a core
//! task.

use nodedb_types::sync::wire::SyncProvenance;

/// The sync stream of one producer, whose high-water mark a sync frame
/// advances.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct RedoSyncStream {
    pub producer_id: u64,
    pub stream_id: u64,
}

impl RedoSyncStream {
    /// The stream whose mark `provenance` advances. Producer zero takes no
    /// part in producer sequencing: its frame advances no mark.
    pub fn of(provenance: &SyncProvenance) -> Option<Self> {
        (provenance.producer_id != 0).then_some(Self {
            producer_id: provenance.producer_id,
            stream_id: provenance.stream_id,
        })
    }
}

/// What a stream marker declares for its content.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub enum RedoStreamKeys {
    /// Every key the content touches beside the plan's collections.
    Declared(DeclaredStreamKeys),
    /// The keys pass the room the final entry leaves them, so the marker
    /// declares none. Its fence footprint is a core task.
    Unbounded,
}

impl Default for RedoStreamKeys {
    /// A declaration of no key.
    fn default() -> Self {
        Self::Declared(DeclaredStreamKeys::default())
    }
}

impl RedoStreamKeys {
    /// The declared keys, `None` when the marker declares none.
    pub fn declared(&self) -> Option<&DeclaredStreamKeys> {
        match self {
            Self::Declared(keys) => Some(keys),
            Self::Unbounded => None,
        }
    }

    /// An estimate of the heap bytes the keys hold.
    pub fn heap_bytes(&self) -> usize {
        self.declared().map_or(0, DeclaredStreamKeys::heap_bytes)
    }
}

/// What a stream marker's content touches beside its plan's collections.
/// Each list is sorted and holds each item once.
///
/// The MessagePack form is a positional array. A marker written before the
/// `crdt` slot existed has four slots and decodes with `crdt` false.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DeclaredStreamKeys {
    /// The collection each entry of the read set names. An empty name
    /// reads the whole vShard.
    pub reads: Vec<String>,
    /// Each materialized-sum source and target the content header names.
    pub sum_collections: Vec<String>,
    /// The sync stream of each sync frame among the ops.
    pub sync_streams: Vec<RedoSyncStream>,
    /// Whether an op writes an edge, an edge cut or a node label.
    pub graph: bool,
    /// Whether an op writes the tenant's CRDT engine state.
    #[serde(default)]
    pub crdt: bool,
}

/// Slots of a marker written before the `crdt` slot.
const PRE_CRDT_SLOTS: usize = 4;
/// Slots of a marker that carries `crdt`.
const SLOTS: usize = PRE_CRDT_SLOTS + 1;

impl zerompk::ToMessagePack for DeclaredStreamKeys {
    fn write<W: zerompk::Write>(&self, writer: &mut W) -> zerompk::Result<()> {
        writer.write_array_len(SLOTS)?;
        self.reads.write(writer)?;
        self.sum_collections.write(writer)?;
        self.sync_streams.write(writer)?;
        writer.write_boolean(self.graph)?;
        writer.write_boolean(self.crdt)
    }
}

impl<'a> zerompk::FromMessagePack<'a> for DeclaredStreamKeys {
    fn read<R: zerompk::Read<'a>>(reader: &mut R) -> zerompk::Result<Self> {
        let slots = reader.read_array_len()?;
        if slots != PRE_CRDT_SLOTS && slots != SLOTS {
            return Err(zerompk::Error::ArrayLengthMismatch {
                expected: SLOTS,
                actual: slots,
            });
        }
        let reads = Vec::<String>::read(reader)?;
        let sum_collections = Vec::<String>::read(reader)?;
        let sync_streams = Vec::<RedoSyncStream>::read(reader)?;
        let graph = reader.read_boolean()?;
        let crdt = if slots == SLOTS {
            reader.read_boolean()?
        } else {
            false
        };
        Ok(Self {
            reads,
            sum_collections,
            sync_streams,
            graph,
            crdt,
        })
    }
}

impl DeclaredStreamKeys {
    /// An estimate of the heap bytes the keys hold.
    pub fn heap_bytes(&self) -> usize {
        let names: usize = self
            .reads
            .iter()
            .chain(&self.sum_collections)
            .map(|name| std::mem::size_of::<String>() + name.len())
            .sum();
        names + std::mem::size_of_val(self.sync_streams.as_slice())
    }
}

#[cfg(test)]
#[path = "summary_tests.rs"]
mod tests;
