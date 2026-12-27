// SPDX-License-Identifier: BUSL-1.1

//! The walk that declares a stream marker's keys from its framed content.
//!
//! The proposer hands the walk each run of whole records it frames or
//! pulls: the header frames, then each resolved part. The walk reads:
//! - the header's materialized-sum sources and targets
//! - the collection of each read
//! - the sync stream and graph state of each op (see [`super::sub_record`])
//!
//! These are the records the Data Plane's validate walk keys. So the
//! declared keys cover every key that walk finds.

use std::collections::BTreeSet;

use nodedb_physical::physical_plan::RedoSumTargets;
use nodedb_types::calvin::VersionedReadEntry;

use crate::wal::RedoSubRecord;
use crate::wal::redo::frame::{RedoContentHeader, RedoFrameTag, RedoFrames, decode_frame};

use super::sub_record::{sub_record_provenance, sub_record_writes_crdt, sub_record_writes_graph};
use super::summary::{DeclaredStreamKeys, RedoStreamKeys, RedoSyncStream};

/// The keys walked so far.
#[derive(Debug, Clone, Default)]
pub struct StreamKeysWalk {
    reads: BTreeSet<String>,
    sum_collections: BTreeSet<String>,
    sync_streams: BTreeSet<RedoSyncStream>,
    graph: bool,
    crdt: bool,
}

impl StreamKeysWalk {
    pub fn new() -> Self {
        Self::default()
    }

    /// The keys of `frames`, a whole framed content.
    pub fn of_frames(frames: &[u8]) -> crate::Result<RedoStreamKeys> {
        let mut walk = Self::new();
        walk.walk(frames)?;
        Ok(walk.keys())
    }

    /// Walk `frames`, a run of whole records. A record that does not decode
    /// is an error.
    pub fn walk(&mut self, frames: &[u8]) -> crate::Result<()> {
        for frame in RedoFrames::new(frames) {
            let (tag, body) = frame?;
            match tag {
                RedoFrameTag::Header => {
                    let header: RedoContentHeader = decode_frame(tag, body)?;
                    self.sum_targets(&header.sum_targets);
                }
                RedoFrameTag::Read => {
                    let read: VersionedReadEntry = decode_frame(tag, body)?;
                    self.reads.insert(read.collection);
                }
                RedoFrameTag::Op => {
                    let sub: RedoSubRecord = decode_frame(tag, body)?;
                    self.op(&sub);
                }
                // A row change, a row source, a message and an identity
                // name no state the install fence keys.
                RedoFrameTag::RowChange
                | RedoFrameTag::RowSource
                | RedoFrameTag::Publish
                | RedoFrameTag::Identity => {}
            }
        }
        Ok(())
    }

    /// Note every source and target collection of `targets`.
    fn sum_targets(&mut self, targets: &[RedoSumTargets]) {
        for targets in targets {
            self.sum_collections.insert(targets.collection.clone());
            self.sum_collections.extend(
                targets
                    .resolved
                    .iter()
                    .map(|target| target.target_collection.clone()),
            );
        }
    }

    /// Note the sync stream and the graph state `sub` writes.
    fn op(&mut self, sub: &RedoSubRecord) {
        self.sync_streams.extend(
            sub_record_provenance(sub)
                .as_ref()
                .and_then(RedoSyncStream::of),
        );
        // The graph decode runs only until an op has set the flag.
        if !self.graph && sub_record_writes_graph(sub) {
            self.graph = true;
        }
        if !self.crdt && sub_record_writes_crdt(sub) {
            self.crdt = true;
        }
    }

    /// The keys walked so far.
    pub fn keys(&self) -> RedoStreamKeys {
        RedoStreamKeys::Declared(DeclaredStreamKeys {
            reads: self.reads.iter().cloned().collect(),
            sum_collections: self.sum_collections.iter().cloned().collect(),
            sync_streams: self.sync_streams.iter().copied().collect(),
            graph: self.graph,
            crdt: self.crdt,
        })
    }
}

#[cfg(test)]
#[path = "walk_tests.rs"]
mod tests;
