// SPDX-License-Identifier: BUSL-1.1

//! The storage-growth and database-write predicates for a replicated entry.
//!
//! A leader proposal gate classifies the entry a proposer built. A
//! plan-carrying entry decodes to its plan. A session transaction's redo
//! carries the flag its proposer computed from the buffered plans.

use crate::control::wal_replication::decode::decode_parsed_entry;
use crate::control::wal_replication::{ReplicatedEntry, ReplicatedWrite};

use super::entry_scope::{EntryScope, entry_scope};
use super::predicate::{plan_adds_storage, plan_is_write};

/// Whether `entry` writes its database, for the mirror gate.
///
/// Calvin redo, Calvin bookkeeping, a backup cut, a surrogate binding and an
/// array schema are exempt: their writes passed the Calvin submit or the
/// metadata proposer, or they write no row. A redo stream's first chunk stands
/// for the stream, so a refused stream opens nothing. Its later chunks and an
/// abandon pass, so a stream already open still ends.
pub fn entry_writes_database(entry: &ReplicatedEntry) -> crate::Result<bool> {
    let database_id = crate::types::DatabaseId::new(entry.database_id);
    Ok(
        match entry_scope(&entry.write, &entry.incarnations, database_id) {
            EntryScope::Collections(_) => true,
            EntryScope::Plan => {
                decode_parsed_entry(entry)?.is_some_and(|(_, (_, _, plan, _))| plan_is_write(&plan))
            }
            EntryScope::Exempt => matches!(
                &entry.write,
                ReplicatedWrite::TopicPublish { .. } | ReplicatedWrite::RedoChunk { index: 0, .. }
            ),
        },
    )
}

/// Whether `entry` can add stored bytes.
///
/// A Calvin redo is exempt here: the Calvin submit classified the
/// transaction before it was sequenced.
pub fn entry_adds_storage(entry: &ReplicatedEntry) -> crate::Result<bool> {
    match &entry.write {
        ReplicatedWrite::TransactionRedo {
            calvin: Some(_), ..
        } => return Ok(false),
        ReplicatedWrite::TransactionRedo { adds_storage, .. } => return Ok(*adds_storage),
        // A put binds a cell surrogate. A delete or erasure names none.
        ReplicatedWrite::ArrayOp { cell_surrogate, .. } => return Ok(cell_surrogate.is_some()),
        // A purge removes rows, and it must pass at any tenant size. A
        // conversion rewrites the rows the tenant already holds. A retention
        // drop removes rows. An aggregate image comes from a bootstrap, which
        // the mirror's tenant limits do not stop midway.
        ReplicatedWrite::TenantPurge { .. }
        | ReplicatedWrite::CollectionConvert { .. }
        | ReplicatedWrite::RetentionDrop { .. }
        | ReplicatedWrite::TimeseriesAggregateImage { .. } => {
            return Ok(false);
        }
        _ => {}
    }
    let database_id = crate::types::DatabaseId::new(entry.database_id);
    match entry_scope(&entry.write, &entry.incarnations, database_id) {
        EntryScope::Exempt => Ok(false),
        // Reached by no entry: the whole-collection scopes are the two
        // variants above. A new one adds storage until it is classified.
        EntryScope::Collections(_) => Ok(true),
        EntryScope::Plan => Ok(decode_parsed_entry(entry)?
            .is_some_and(|(_, (_, _, plan, _))| plan_adds_storage(&plan))),
    }
}

#[cfg(test)]
#[path = "entry_storage_tests.rs"]
mod tests;
