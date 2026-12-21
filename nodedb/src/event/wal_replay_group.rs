// SPDX-License-Identifier: BUSL-1.1

//! Event Plane replay of a write's `WriteGroup` records.
//!
//! The records of one write group carry the rows one write stored. Every
//! event the write emitted live names the group's origin LSN as its record
//! position: the origin is the LSN the write ran at on its core. So every
//! event rebuilt from any record of the group names the origin too, and the
//! delivery guard refuses a rebuilt copy of an event the ring already
//! delivered, and the reverse.

use nodedb_wal::record::RecordType;

use crate::engine::timeseries::install_outcome::TsOutcomeIndex;
use crate::event::types::{RecordPosition, WriteEvent};
use crate::event::wal_replay::{apply_committed_row_metadata, single_row_events};
use crate::event::wal_replay_kind::row_kind;
use crate::event::wal_replay_scope::{ReplayScope, RowSources};
use crate::types::Lsn;

/// The events of one `WriteGroup` record, each at the group's origin.
///
/// Malformed payloads return errors without publishing partial events.
pub(super) fn group_record_events(
    payload: &[u8],
    scope: &ReplayScope,
    outcomes: &TsOutcomeIndex,
    sequence: &mut u64,
) -> crate::Result<Vec<WriteEvent>> {
    let group = crate::wal::WriteGroupRecord::from_bytes(payload)?;
    let mut next_sequence = *sequence;
    let origin = Lsn::new(group.group.origin_at(scope.lsn.as_u64()));
    // A continuation of a committed transaction record rebuilds its rows as
    // the record's own rows rebuild: committed sources and net kinds.
    let scope = match &group.redo {
        Some(_) => ReplayScope {
            sources: RowSources::committed_redo(scope.sources.other),
            ..*scope
        },
        None => *scope,
    };
    let mut events = Vec::new();
    for mut sub in group.ops {
        if let Some(installed) =
            crate::wal::redo::installed_document::InstalledDocumentRedo::<u32>::decode(
                &sub.payload,
            )?
        {
            sub.payload = installed.resolve(&group.schemas)?.encode()?;
        }
        let Some(record_type) = RecordType::from_raw(sub.record_type) else {
            continue;
        };
        if let Some(kind) = row_kind(record_type) {
            events.extend(single_row_events(
                kind,
                &sub.payload,
                &scope,
                outcomes,
                &mut next_sequence,
            )?);
        }
    }
    if let Some(continued) = &group.redo {
        apply_committed_row_metadata(
            &mut events,
            &crate::wal::RowSourceIndex::new(&continued.row_sources),
            &continued.row_changes,
            &scope,
        );
    }
    for event in &mut events {
        event.record = Some(RecordPosition::first(origin));
    }
    *sequence = next_sequence;
    Ok(events)
}

#[cfg(test)]
#[path = "wal_replay_group_tests.rs"]
mod tests;
