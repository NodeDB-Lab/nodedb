// SPDX-License-Identifier: BUSL-1.1

//! Settle the committed records restart replay judged, before the node
//! serves.
//!
//! - A refused record is cancelled as the live refusal cancels it: one
//!   `WriteAborted` marker for the record and one for each record of its
//!   group's start and its boundary. A final refusal's markers carry the
//!   record's apply key, so the proposal ledger counts the refusal as the
//!   entry's outcome.
//! - A passed record's group closes with one part with no rows, as a live
//!   install's group does. A record whose fold rows replay stored closes
//!   through those rows instead (see [`super::close_replayed_groups`]).
//!
//! Every core stores each verdict durably before replay goes past the
//! record, so a crash before these records are durable leaves the next boot
//! the same verdicts.

use std::collections::HashSet;

use crate::types::{DatabaseId, Lsn, TenantId, VShardId};
use crate::wal::manager::{NO_APPLY_KEY, WalManager};
use crate::wal::{BootVerdict, BootVerdictOutcome, WriteGroup, WriteGroupRecord, WriteSetCapture};

/// Cancel each refused record of `verdicts` and close the group of each
/// passed one, then make the records durable. `captures` are the write sets
/// replay stored: a passed record among them closes through its own parts.
/// Returns whether it appended a record.
pub fn close_judged_redos(
    wal: &WalManager,
    verdicts: &[BootVerdict],
    captures: &[WriteSetCapture],
) -> crate::Result<bool> {
    let captured: HashSet<u64> = captures.iter().map(|capture| capture.origin).collect();
    let mut appended = false;
    for verdict in verdicts {
        let judged = &verdict.judged;
        let (tenant_id, vshard_id, database_id) = (
            TenantId::new(judged.tenant_id),
            VShardId::new(judged.vshard_id),
            DatabaseId::new(judged.database_id),
        );
        match verdict.outcome {
            BootVerdictOutcome::Refused { final_refusal } => {
                let marker_key = if final_refusal {
                    judged.apply_key
                } else {
                    NO_APPLY_KEY
                };
                let appender = wal.appender(marker_key);
                for lsn in std::iter::once(judged.lsn).chain(judged.members.iter().copied()) {
                    appender.append_write_aborted(
                        tenant_id,
                        vshard_id,
                        database_id,
                        Lsn::new(lsn),
                    )?;
                }
                appended = true;
            }
            BootVerdictOutcome::Passed => {
                if captured.contains(&judged.lsn) {
                    continue;
                }
                // The part carries the apply key, event source and commit
                // instant of the record it closes, as every part of a write
                // does.
                wal.appender(judged.apply_key)
                    .with_event_source(judged.event_source)
                    .with_commit_hlc(judged.commit_hlc)
                    .append_write_group(
                        tenant_id,
                        vshard_id,
                        database_id,
                        &WriteGroupRecord {
                            schemas: Vec::new(),
                            group: WriteGroup::part_of(judged.lsn, 1, 1),
                            ops: Vec::new(),
                            redo: None,
                        },
                    )?;
                appended = true;
            }
        }
    }
    if appended {
        wal.sync()?;
    }
    Ok(appended)
}

#[cfg(test)]
#[path = "judged_tests.rs"]
mod tests;
