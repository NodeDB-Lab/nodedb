// SPDX-License-Identifier: BUSL-1.1

//! The newest backed-up sync-frame version a RESTORE sets again above the
//! destination's newer frames.
//!
//! A restored row's frame versions install at their source ordinals. A
//! version below the row's newest stored frame is history only. A
//! destination frame above the backup's newest one, at or below the
//! RESTORE's cut, holds the row's current text. The resolve adds the
//! backup's newest frame once more, stamped above it (`restore_reassert`).
//! A destination frame above the cut is a write that followed the RESTORE.
//! It stays current, as a document version above the cut does.
//!
//! A backed-up tombstone is set again only over a live destination frame.
//! A row the destination already holds absent stays as it is.

use std::collections::BTreeMap;

use nodedb_types::{Surrogate, TenantId};
use nodedb_wal::record::{FtsDeletePayload, FtsIndexPayload, RecordType};

use crate::data::executor::core_loop::CoreLoop;
use crate::wal::RedoSubRecord;

use super::restore_reassert::RestoreScope;

/// One restored frame version: a frame with pairs, or a tombstone.
pub(super) enum RestoredFrame {
    Index(FtsIndexPayload),
    Delete(FtsDeletePayload),
}

impl RestoredFrame {
    /// The restored frame version `payload` carries. `None` for a record
    /// that is no frame version at a source ordinal.
    pub(super) fn decode(record_type: u32, payload: &[u8]) -> crate::Result<Option<Self>> {
        let frame = match RecordType::from_raw(record_type) {
            Some(RecordType::FtsIndex) => Self::Index(FtsIndexPayload::from_bytes(payload)?),
            Some(RecordType::FtsDelete) => Self::Delete(FtsDeletePayload::from_bytes(payload)?),
            _ => return Ok(None),
        };
        Ok((frame.sys_from().is_some() && frame.doc_id().is_some()).then_some(frame))
    }

    fn sys_from(&self) -> Option<i64> {
        match self {
            Self::Index(index) => index.sys_from,
            Self::Delete(delete) => delete.sys_from,
        }
    }

    fn collection(&self) -> &str {
        match self {
            Self::Index(index) => &index.collection,
            Self::Delete(delete) => &delete.collection,
        }
    }

    fn doc_id(&self) -> Option<&str> {
        match self {
            Self::Index(index) => Some(&index.doc_id),
            Self::Delete(delete) => delete.doc_id.as_deref(),
        }
    }

    /// The sub-record of this version at `stamp`.
    fn at(self, stamp: i64) -> crate::Result<RedoSubRecord> {
        let (record_type, payload) = match self {
            Self::Index(index) => (RecordType::FtsIndex, index.at_sys_from(stamp).to_bytes()?),
            Self::Delete(delete) => (RecordType::FtsDelete, delete.at_sys_from(stamp).to_bytes()?),
        };
        Ok(RedoSubRecord {
            record_type: record_type as u32,
            payload,
        })
    }
}

/// The newest restored frame version of each row in one batch, keyed by
/// `(collection, doc_id)`.
#[derive(Default)]
pub(super) struct NewestFrames {
    rows: BTreeMap<(String, String), RestoredFrame>,
}

impl NewestFrames {
    /// Keep `frame` when it is its row's newest version so far.
    pub(super) fn note(&mut self, frame: RestoredFrame) {
        let Some(doc_id) = frame.doc_id() else {
            return;
        };
        let key = (frame.collection().to_string(), doc_id.to_string());
        let newer = self
            .rows
            .get(&key)
            .is_none_or(|held| held.sys_from() <= frame.sys_from());
        if newer {
            self.rows.insert(key, frame);
        }
    }
}

/// The surrogate a frame's hex `doc_id` names, as the frame's apply reads it.
fn frame_surrogate(collection: &str, doc_id: &str) -> crate::Result<Surrogate> {
    u32::from_str_radix(doc_id, 16)
        .map(Surrogate::new)
        .map_err(|e| crate::Error::Serialization {
            format: "wal".into(),
            detail: format!(
                "restore resolve: frame of '{collection}' names doc_id '{doc_id}', not a hex \
                 surrogate: {e}"
            ),
        })
}

impl CoreLoop {
    /// The versions that set each row of `newest` to its newest backed-up
    /// frame again, for every row the destination holds a newer frame of
    /// at or below the RESTORE's cut.
    pub(super) fn reassert_restored_frames(
        &self,
        scope: RestoreScope,
        newest: NewestFrames,
    ) -> crate::Result<Vec<RedoSubRecord>> {
        let mut out = Vec::new();
        for ((collection, doc_id), frame) in newest.rows {
            let Some(backup_newest) = frame.sys_from() else {
                continue;
            };
            let surrogate = frame_surrogate(&collection, &doc_id)?;
            let head = self.inverted.synced_text_head(
                scope.database_id.as_u64(),
                TenantId::new(scope.tid),
                &collection,
                surrogate,
            )?;
            let Some(stamp) = scope.reassert_stamp(backup_newest, head.map(|h| h.ordinal)) else {
                continue;
            };
            if matches!(frame, RestoredFrame::Delete(_)) && head.is_some_and(|h| h.tombstone) {
                continue;
            }
            out.push(frame.at(stamp)?);
        }
        Ok(out)
    }
}

#[cfg(test)]
#[path = "restore_synced_text_tests.rs"]
mod tests;
