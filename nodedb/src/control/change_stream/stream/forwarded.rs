// SPDX-License-Identifier: BUSL-1.1

//! The receiving side of a forwarded feed: a node that does not replicate a
//! data group takes the group's runs from the group's leader.
//!
//! A run is taken only once the journal holds it, so a crash never loses an
//! event this node acked. A run the journal does not write is refused
//! whole: the ring takes none of it, and the leader sends the stretch again
//! from this node's position. Every answer carries that position: the node
//! holds every event of the partition up to it, durably.
//!
//! The ring skips every change at or below the feed's `through`, and the
//! journal keys each row by its position, so a run that arrives twice
//! publishes once. A leader feeds from the position this node reported, so
//! a run starts at or below it, except the one hole a leader sends when it
//! no longer holds the events above that position.

use nodedb_types::RowIdentity;

use crate::control::change_stream::journal::codec::JournalRow;
use crate::control::cluster::metadata_applier::MetadataApplyWedge;
use crate::event::cdc::CdcOffset;
use crate::event::cross_shard::types::{NotifyAnswer, NotifyBroadcastMsg, NotifyBroadcastReply};
use crate::types::{DatabaseId, Lsn, TenantId};

use super::bus::ChangeStream;
use super::ring::{ChangeRun, PositionedChange};
use super::{ChangeEvent, ChangeOperation, ChangePartition, RunOutcome};

impl ChangeStream {
    /// Answer a run or a probe the leader of a partition forwarded. The
    /// reply carries this node's position in the partition. A halt of the
    /// partition records itself on `wedge`.
    pub fn deliver_remote_notify(
        &self,
        msg: &NotifyBroadcastMsg,
        wedge: &MetadataApplyWedge,
    ) -> NotifyBroadcastReply {
        let Some(partition) = msg.partition() else {
            tracing::warn!(
                kind = msg.partition_kind,
                "change run names an unknown partition kind"
            );
            return NotifyBroadcastReply {
                answer: NotifyAnswer::Rejected {
                    detail: format!("unknown partition kind {}", msg.partition_kind),
                },
                through: None,
            };
        };
        let answer = if msg.probe {
            NotifyAnswer::Taken
        } else {
            match self.publish_run(run_of(partition, msg), wedge) {
                RunOutcome::Durable => NotifyAnswer::Taken,
                RunOutcome::Refused(detail) => NotifyAnswer::Refused { detail },
            }
        };
        match self.durable_through(partition) {
            Ok(through) => NotifyBroadcastReply { answer, through },
            Err(error) => {
                let ChangePartition(group_id) = partition;
                crate::diag::change_journal_failed(group_id, "forwarded position read", &error);
                NotifyBroadcastReply {
                    answer: NotifyAnswer::Refused {
                        detail: format!("the change journal's position did not read: {error}"),
                    },
                    through: None,
                }
            }
        }
    }

    /// The position up to which this node's journal holds every event of
    /// `partition`. `None` when it never journaled the partition.
    ///
    /// A node that replicated the group before holds settled events in its
    /// ring that its journal can lack: the floor save that journals them
    /// never came. Its ring position can therefore lie above this one, and
    /// a leader that feeds from this one sends those events again.
    pub(crate) fn durable_through(
        &self,
        partition: ChangePartition,
    ) -> crate::Result<Option<CdcOffset>> {
        match self.journal.get() {
            Some(journal) => journal.through(partition),
            None => Ok(None),
        }
    }

    /// Publish a run the leader of its partition forwarded, once the
    /// journal holds it.
    ///
    /// - The journal holds every change of the run already: the run is
    ///   [`RunOutcome::Durable`], and nothing is written again.
    /// - The write succeeds: the ring takes the changes it lacks, the
    ///   settled events pending for the journal that the run covers leave
    ///   memory, a halt the write paid clears from `wedge`, and the run is
    ///   [`RunOutcome::Durable`].
    /// - The write fails: the ring takes nothing, and the run is
    ///   [`RunOutcome::Refused`]. The failure counts toward the partition's
    ///   halt with the run's new events (see [`super::journal_debt`]).
    pub(crate) fn publish_run(&self, run: ChangeRun, wedge: &MetadataApplyWedge) -> RunOutcome {
        let ChangePartition(group_id) = run.partition;
        let Some(journal) = self.journal.get() else {
            return RunOutcome::Refused("the change journal is not attached yet".into());
        };
        let durable = match journal.through(run.partition) {
            Ok(durable) => durable,
            Err(error) => {
                crate::diag::change_journal_failed(group_id, "forwarded position read", &error);
                return RunOutcome::Refused(error.to_string());
            }
        };
        let held = durable.is_some_and(|through| {
            run.after.is_some_and(|after| after <= through) && run.through <= through
        });
        if held {
            return RunOutcome::Durable;
        }
        let (feed_after, fresh) = {
            let state = self.lock();
            let fresh = state.ring.fresh_in(&run);
            let fresh = fresh.first().map(|first| (fresh.len(), first.position));
            (state.ring.floor_after(&run), fresh)
        };
        let written = journal.persist(
            run.partition,
            feed_after,
            run.through,
            run.changes.iter().map(JournalRow::of_positioned),
        );
        match written {
            Ok(()) => {
                {
                    let mut guard = self.lock();
                    let state = &mut *guard;
                    state.debt.paid(group_id);
                    // Events this node settled as a replica, which the run
                    // journaled: they no longer wait for a floor save.
                    if let Some(pending) = state.group_pending.get_mut(&group_id) {
                        let covered =
                            pending.partition_point(|event| event.position() <= run.through);
                        pending.drain(..covered);
                        state.held.sub(covered);
                    }
                    self.append_locked(state, run);
                }
                self.clear_journal_halts(wedge);
                RunOutcome::Durable
            }
            Err(error) => {
                crate::diag::change_journal_failed(group_id, "forwarded run write", &error);
                self.lock().debt.failed(group_id, &error);
                self.journal_halts_with(group_id, fresh, wedge);
                tracing::error!(
                    group_id,
                    %error,
                    "journaling a forwarded change run failed; the run is refused, and its \
                     leader sends it again"
                );
                RunOutcome::Refused(error.to_string())
            }
        }
    }
}

/// The run `msg` carries, of `partition`.
fn run_of(partition: ChangePartition, msg: &NotifyBroadcastMsg) -> ChangeRun {
    let changes = msg
        .changes
        .iter()
        .map(|change| PositionedChange {
            position: change.position,
            database_id: DatabaseId::new(change.database_id),
            event: ChangeEvent {
                lsn: Lsn::new(change.lsn),
                tenant_id: TenantId::new(change.tenant_id),
                collection: change.collection.clone(),
                // The wire carries the identity as text; wrap it verbatim.
                document_id: RowIdentity::from_user_key(change.document_id.clone()),
                operation: parse_operation(&change.operation),
                timestamp_ms: change.timestamp_ms,
                after: None,
            },
        })
        .collect();
    ChangeRun {
        partition,
        after: Some(msg.after),
        through: msg.through,
        changes,
    }
}

fn parse_operation(operation: &str) -> ChangeOperation {
    match operation {
        "UPDATE" => ChangeOperation::Update,
        "DELETE" => ChangeOperation::Delete,
        _ => ChangeOperation::Insert,
    }
}

#[cfg(test)]
#[path = "forwarded_tests.rs"]
mod tests;
