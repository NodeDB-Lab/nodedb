// SPDX-License-Identifier: BUSL-1.1

//! A committed transaction record too large for one WAL record.
//!
//! One WAL record holds at most the writer's `max_payload` bytes. A larger
//! `TransactionRedo` record splits: the origin record keeps every field and
//! the sub-records that fit, and each continuation is a `WriteGroup` record
//! of the origin's group (see [`super::group::WriteGroup::continuing`]) with
//! the next sub-records in order. A continuation carries the row metadata its
//! events read. Replay applies a continuation's sub-records at the origin's
//! LSN, after the origin's own, so the split changes no applied order. A
//! restore keeps the continuations only with their whole group.

use serde::{Deserialize, Serialize};

use super::record::{RedoRecord, RedoSubRecord};
use super::row_changes::RedoRowChange;
use super::row_sources::RedoRowSource;

/// Bytes one sub-record's encoding adds beyond its payload, at most.
pub const SUB_RECORD_OVERHEAD: usize = 32;

/// Bytes a record's encoding adds beyond its fields, at most.
pub const RECORD_OVERHEAD: usize = 64;

/// The metadata of a committed transaction record a continuation carries:
/// which rows ran with another source, each row's net kind, and the pins
/// its rows derive under. Replay reads the pins from here when the WAL
/// holds no origin record.
#[derive(
    Debug,
    Clone,
    Default,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
#[msgpack(map)]
pub struct ContinuedRedo {
    pub row_sources: Vec<RedoRowSource>,
    pub row_changes: Vec<RedoRowChange>,
    #[serde(
        default,
        skip_serializing_if = "nodedb_physical::physical_plan::RedoPins::is_empty"
    )]
    pub pins: nodedb_physical::physical_plan::RedoPins,
}

/// A committed transaction record split to fit the WAL record limit.
#[derive(Debug)]
pub struct SplitRedo {
    /// The origin record: every field, with the sub-records that fit.
    pub origin: RedoRecord,
    /// The sub-records of each continuation, in order.
    pub continuations: Vec<Vec<RedoSubRecord>>,
    /// The row metadata every continuation carries.
    pub metadata: ContinuedRedo,
}

/// Split `record` so no record exceeds `max_payload` bytes.
pub fn split_redo(record: &RedoRecord, max_payload: usize) -> crate::Result<SplitRedo> {
    let metadata = ContinuedRedo {
        row_sources: record.row_sources.clone(),
        row_changes: record.row_changes.clone(),
        pins: record.pins.clone(),
    };
    let mut origin = record.clone();
    origin.ops = Vec::new();
    let origin_budget = remaining(max_payload, origin.to_bytes()?.len())?;
    let continuation_budget = remaining(
        max_payload,
        super::group::WriteGroupRecord {
            schemas: Vec::new(),
            group: super::group::WriteGroup::continuing(u64::MAX, u32::MAX),
            ops: Vec::new(),
            redo: Some(metadata.clone()),
        }
        .to_bytes()?
        .len(),
    )?;

    let mut chunks: Vec<Vec<RedoSubRecord>> = vec![Vec::new()];
    let mut used = 0usize;
    for op in &record.ops {
        let cost = op.payload.len().saturating_add(SUB_RECORD_OVERHEAD);
        let budget = if chunks.len() == 1 {
            origin_budget
        } else {
            continuation_budget
        };
        let fits = used.saturating_add(cost) <= budget;
        let chunk_empty = chunks.last().is_none_or(Vec::is_empty);
        if !fits && !chunk_empty {
            chunks.push(Vec::new());
            used = 0;
        }
        let budget = if chunks.len() == 1 {
            origin_budget
        } else {
            continuation_budget
        };
        if cost > budget {
            return Err(crate::Error::Internal {
                detail: format!(
                    "a transaction sub-record of {} bytes exceeds the WAL record limit of \
                     {max_payload} bytes",
                    op.payload.len()
                ),
            });
        }
        used = used.saturating_add(cost);
        if let Some(chunk) = chunks.last_mut() {
            chunk.push(op.clone());
        }
    }
    let mut chunks = chunks.into_iter();
    origin.ops = chunks.next().unwrap_or_default();
    Ok(SplitRedo {
        origin,
        continuations: chunks.collect(),
        metadata,
    })
}

/// The bytes left for sub-records in a record whose other fields encode to
/// `fixed` bytes.
fn remaining(max_payload: usize, fixed: usize) -> crate::Result<usize> {
    max_payload
        .checked_sub(fixed.saturating_add(RECORD_OVERHEAD))
        .ok_or(crate::Error::Internal {
            detail: format!(
                "a transaction record's row metadata of {fixed} bytes exceeds the WAL record \
                 limit of {max_payload} bytes"
            ),
        })
}

#[cfg(test)]
#[path = "continuation_tests.rs"]
mod tests;
