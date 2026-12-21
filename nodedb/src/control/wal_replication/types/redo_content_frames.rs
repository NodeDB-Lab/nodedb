// SPDX-License-Identifier: BUSL-1.1

//! The framed form of a [`RedoContent`]: the bytes a chunk stream carries.
//!
//! The first record is the header. The header frames follow it: messages,
//! identities and reads. The resolved lists come last: row sources,
//! sub-records and row changes. Each list keeps its order. The resolving
//! core frames the resolved lists, and the proposer frames the rest, so a
//! proposer joins the parts it pulls to its own header frames.

use nodedb_physical::physical_plan::{RedoPins, RedoSumTargets};

use nodedb_types::calvin::VersionedReadEntry;

use super::redo_chunk_wire::RedoContent;
use super::transaction_redo_wire::ReplicatedIdentity;
use crate::wal::RedoRecord;
use crate::wal::redo::frame::{
    RedoContentHeader, RedoFrameTag, RedoFrames, decode_frame, push_frame,
};

fn malformed(detail: String) -> crate::Error {
    crate::Error::Serialization {
        format: "framed redo content".into(),
        detail,
    }
}

/// The parts of a redo's content a framer reads, by reference. A framer
/// frames each item as it reads it and copies no list.
pub struct RedoContentView<'a, I: Iterator<Item = ReplicatedIdentity>> {
    pub redo: &'a RedoRecord,
    pub sum_targets: &'a [RedoSumTargets],
    /// The identities, made one at a time as the framer reads them.
    pub identities: I,
    pub reads: &'a [VersionedReadEntry],
    pub pins: &'a RedoPins,
}

impl<I: Iterator<Item = ReplicatedIdentity>> RedoContentView<'_, I> {
    /// Append the header record and the header frames: messages,
    /// identities and reads.
    pub fn push_header_frames(self, out: &mut Vec<u8>) -> crate::Result<()> {
        let header = RedoContentHeader {
            version: self.redo.version,
            calvin_stamp: self.redo.calvin_stamp.clone(),
            cross_shard_applied: self.redo.cross_shard_applied.clone(),
            user_roles: self.redo.user_roles.clone(),
            sum_targets: self.sum_targets.to_vec(),
            pins: self.pins.clone(),
        };
        push_frame(out, RedoFrameTag::Header, &header)?;
        for publish in &self.redo.publishes {
            push_frame(out, RedoFrameTag::Publish, publish)?;
        }
        for identity in self.identities {
            push_frame(out, RedoFrameTag::Identity, &identity)?;
        }
        for read in self.reads {
            push_frame(out, RedoFrameTag::Read, read)?;
        }
        Ok(())
    }

    /// The whole content framed: the header frames, then the resolved
    /// lists.
    pub fn to_framed(self) -> crate::Result<Vec<u8>> {
        let redo = self.redo;
        let mut out = Vec::new();
        self.push_header_frames(&mut out)?;
        for source in &redo.row_sources {
            push_frame(&mut out, RedoFrameTag::RowSource, source)?;
        }
        for op in &redo.ops {
            push_frame(&mut out, RedoFrameTag::Op, op)?;
        }
        for change in &redo.row_changes {
            push_frame(&mut out, RedoFrameTag::RowChange, change)?;
        }
        Ok(out)
    }
}

impl RedoContent {
    /// This content as a framer reads it.
    pub fn view(
        &self,
    ) -> RedoContentView<'_, std::iter::Cloned<std::slice::Iter<'_, ReplicatedIdentity>>> {
        RedoContentView {
            redo: &self.redo,
            sum_targets: &self.sum_targets,
            identities: self.identities.iter().cloned(),
            reads: &self.reads,
            pins: &self.pins,
        }
    }

    /// Append the header record and the header frames: messages,
    /// identities and reads.
    pub fn push_header_frames(&self, out: &mut Vec<u8>) -> crate::Result<()> {
        self.view().push_header_frames(out)
    }

    /// The whole content framed: the header frames, then the resolved
    /// lists.
    pub fn to_framed(&self) -> crate::Result<Vec<u8>> {
        self.view().to_framed()
    }

    /// Decode framed content. The first record must be the one header, and
    /// every record must decode.
    pub fn from_framed(bytes: &[u8]) -> crate::Result<Self> {
        let mut frames = RedoFrames::new(bytes);
        let header: RedoContentHeader = match frames.next() {
            Some(Ok((RedoFrameTag::Header, body))) => decode_frame(RedoFrameTag::Header, body)?,
            Some(Ok((tag, _))) => {
                return Err(malformed(format!(
                    "the first record is a {tag:?} record, not the header"
                )));
            }
            Some(Err(e)) => return Err(e),
            None => return Err(malformed("the content holds no record".into())),
        };
        let mut content = RedoContent {
            redo: RedoRecord {
                version: header.version,
                ops: Vec::new(),
                calvin_stamp: header.calvin_stamp,
                cross_shard_applied: header.cross_shard_applied,
                row_sources: Vec::new(),
                publishes: Vec::new(),
                row_changes: Vec::new(),
                user_roles: header.user_roles,
                sum_targets: Vec::new(),
                pins: RedoPins::default(),
            },
            sum_targets: header.sum_targets,
            identities: Vec::new(),
            reads: Vec::new(),
            pins: header.pins,
        };
        for frame in frames {
            let (tag, body) = frame?;
            match tag {
                RedoFrameTag::Header => {
                    return Err(malformed("the content holds a second header".into()));
                }
                RedoFrameTag::Op => content.redo.ops.push(decode_frame(tag, body)?),
                RedoFrameTag::RowChange => content.redo.row_changes.push(decode_frame(tag, body)?),
                RedoFrameTag::RowSource => content.redo.row_sources.push(decode_frame(tag, body)?),
                RedoFrameTag::Publish => content.redo.publishes.push(decode_frame(tag, body)?),
                RedoFrameTag::Identity => content.identities.push(decode_frame(tag, body)?),
                RedoFrameTag::Read => content.reads.push(decode_frame(tag, body)?),
            }
        }
        Ok(content)
    }
}

#[cfg(test)]
#[path = "redo_content_frames_tests.rs"]
mod tests;
