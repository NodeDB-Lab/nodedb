// SPDX-License-Identifier: BUSL-1.1

//! The one read-only decision every write gate calls for a mirror database.
//!
//! A mirror takes its rows and its schema from its source. Every other writer
//! is refused, so the mirror never holds what its source does not.
//!
//! Gates:
//! - the write funnel, for a write with no replicated form;
//! - the leader proposal gate, for every replicated entry;
//! - the Calvin submit, for a sequenced transaction;
//! - the authorized dispatch door and CONVERT, which skip the funnel;
//! - the metadata proposer, for object DDL.
//!
//! Each gate runs before its write has an order. A committed entry applies on
//! every replica with no gate, so no replica refuses what another applied.
//!
//! The mirror applier stamps its writes [`EventSource::RaftFollower`], the one
//! source that passes. Its proposals also carry a mirror stamp. The leader
//! proposal gate refuses a `RaftFollower` proposal with no stamp, so no path
//! reaches a mirror's log by naming that source alone.

use nodedb_cluster::{METADATA_GROUP_ID, WaitOutcome};

use crate::control::catalog_entry::CatalogEntry;
use crate::control::mirror::MirrorFence;
use crate::control::server::pgwire::ddl::database::{
    MirrorReadOutcome, check_mirror_read_consistency,
};
use crate::control::server::shared::session::read_scope;
use crate::control::state::SharedState;
use crate::control::wal_replication::ReplicatedEntry;
use crate::event::EventSource;
use crate::types::{DatabaseId, RequestId};

/// Refuse a write of `source` to a mirror that is not promoted. `is_write`
/// runs only for such a database, so a write elsewhere never classifies its
/// plan.
pub(crate) fn check_mirror_writable(
    state: &SharedState,
    database_id: DatabaseId,
    source: EventSource,
    is_write: impl FnOnce() -> crate::Result<bool>,
) -> crate::Result<()> {
    decide_write(&state.mirror.fence, database_id, source, is_write)
}

/// Refuse a proposal to a mirror that no mirror applier made. Only the leader
/// proposal gate calls it: a proposal's envelope is where the stamp lives.
pub(crate) fn check_mirror_proposal(
    state: &SharedState,
    entry: &ReplicatedEntry,
    is_write: impl FnOnce() -> crate::Result<bool>,
) -> crate::Result<()> {
    decide_proposal(
        &state.mirror.fence,
        DatabaseId::new(entry.database_id),
        EventSource::from(entry.event_source),
        entry.mirror.is_some(),
        is_write,
    )
}

fn decide_proposal(
    fence: &MirrorFence,
    database_id: DatabaseId,
    source: EventSource,
    stamped: bool,
    is_write: impl FnOnce() -> crate::Result<bool>,
) -> crate::Result<()> {
    match (source, stamped) {
        (EventSource::RaftFollower, true) => Ok(()),
        // A bootstrap's re-issue. No cut holds it: its rows go in before the
        // mirror takes its first cut.
        (EventSource::RaftFollower, false) if fence.is_bootstrapping(database_id) => Ok(()),
        (EventSource::RaftFollower, false) => refuse_if_write(fence, database_id, is_write),
        (
            EventSource::User
            | EventSource::Trigger
            | EventSource::CrdtSync
            | EventSource::Deferred
            | EventSource::ImplicitClient
            | EventSource::Restore
            | EventSource::InternalSink,
            _,
        ) => decide_write(fence, database_id, source, is_write),
    }
}

fn decide_write(
    fence: &MirrorFence,
    database_id: DatabaseId,
    source: EventSource,
    is_write: impl FnOnce() -> crate::Result<bool>,
) -> crate::Result<()> {
    if !source_is_gated(source) {
        return Ok(());
    }
    refuse_if_write(fence, database_id, is_write)
}

fn refuse_if_write(
    fence: &MirrorFence,
    database_id: DatabaseId,
    is_write: impl FnOnce() -> crate::Result<bool>,
) -> crate::Result<()> {
    let Some(database) = fence.read_only_name(database_id) else {
        return Ok(());
    };
    if is_write()? {
        Err(crate::Error::MirrorReadOnly {
            database: database.to_string(),
        })
    } else {
        Ok(())
    }
}

/// Whether writes of `source` pass the mirror gate.
///
/// A restore differs from the storage quota's rule: it reinstates rows the
/// mirror's source never wrote, so it is refused too.
fn source_is_gated(source: EventSource) -> bool {
    match source {
        EventSource::User
        | EventSource::Trigger
        | EventSource::CrdtSync
        | EventSource::Deferred
        | EventSource::ImplicitClient
        | EventSource::Restore => true,
        EventSource::RaftFollower | EventSource::InternalSink => false,
    }
}

/// Refuse a catalog commit that changes objects in a mirror.
///
/// A commit that drops the database passes for that database: `DROP DATABASE`
/// carries a delete for each object inside it, ahead of the descriptor's. A
/// `REBOOTSTRAP` carries the same deletes and its status step.
pub(crate) fn check_mirror_ddl(state: &SharedState, entries: &[CatalogEntry]) -> crate::Result<()> {
    decide_ddl(&state.mirror.fence, entries)
}

fn decide_ddl(fence: &MirrorFence, entries: &[CatalogEntry]) -> crate::Result<()> {
    for entry in entries {
        for database_id in entry.mirror_scope().into_iter().flatten() {
            let Some(database) = fence.read_only_name(database_id) else {
                continue;
            };
            if !drops_database(entries, database_id) {
                return Err(crate::Error::MirrorReadOnly {
                    database: database.to_string(),
                });
            }
        }
    }
    Ok(())
}

fn drops_database(entries: &[CatalogEntry], database_id: DatabaseId) -> bool {
    let id = database_id.as_u64();
    entries.iter().any(|entry| {
        matches!(entry, CatalogEntry::DeleteDatabase { db_id } if *db_id == id)
            || matches!(
                entry,
                CatalogEntry::StepMirrorStatus {
                    database_id: stepped,
                    step: nodedb_types::MirrorStatusStep::Rebootstrap,
                } if *stepped == id
            )
    })
}

/// Refuse a read the running statement's consistency level cannot take from a
/// mirror that is not promoted.
pub(crate) fn check_mirror_read(state: &SharedState, database_id: DatabaseId) -> crate::Result<()> {
    if state.mirror.fence.read_only_name(database_id).is_none() {
        return Ok(());
    }
    let catalog = state.credentials.catalog();
    let Some(descriptor) = catalog.get_database(database_id)? else {
        return Ok(());
    };
    let Some(origin) = descriptor.mirror_origin.as_ref() else {
        return Ok(());
    };
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or(std::time::Duration::ZERO)
        .as_millis() as u64;
    match check_mirror_read_consistency(catalog, database_id, origin, read_scope::current(), now_ms)
    {
        MirrorReadOutcome::ServeLocally => Ok(()),
        MirrorReadOutcome::Reject { message, .. } => Err(crate::Error::StaleReadNotLeader {
            database: descriptor.name.clone(),
            source_cluster: origin.source_cluster.clone(),
            detail: message,
        }),
    }
}

/// Wait until this node applied the catalog an entry's proposer planned
/// against, so the gate judges the entry by that catalog.
///
/// Without the wait, a leader behind its proposer admits a write to a mirror
/// it has not applied yet, and refuses a write to one already promoted. The
/// wait holds no key. The entry's apply waits for the same floor, so it adds
/// no dependency the entry does not already have.
pub(crate) async fn await_entry_metadata_floor(
    state: &SharedState,
    floor: u64,
    deadline: tokio::time::Instant,
) -> crate::Result<()> {
    let watcher = state.applied_index_watcher(METADATA_GROUP_ID);
    if floor == 0 || watcher.current() >= floor {
        return Ok(());
    }
    match watcher.wait_for_async(floor, deadline.into_std()).await {
        WaitOutcome::Reached => Ok(()),
        WaitOutcome::TimedOut => Err(crate::Error::DeadlineExceeded {
            request_id: RequestId::new(0),
        }),
        WaitOutcome::GroupGone => Err(crate::Error::Internal {
            detail: format!(
                "the metadata group left this node before it applied index {floor}, the catalog \
                 a proposed write was planned against; retry the write on another node"
            ),
        }),
    }
}

#[cfg(test)]
#[path = "mirror_gate_tests.rs"]
mod tests;
