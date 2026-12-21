// SPDX-License-Identifier: BUSL-1.1

//! Cross-shard reads recorded into the transaction read-set.
//!
//! Some reads span many vShards through a coordinator that holds no session:
//!
//! - A cluster graph read (a MATCH, a walk, a gathered algorithm) reads edges
//!   on many key vShards.
//! - A cluster array read (a slice or an aggregate) reads cells on many tile
//!   vShards.
//!
//! The coordinator notes every vShard it read in the connection scope
//! ([`note`]). Each protocol records the noted reads when the request ends
//! ([`record_pending`]).
//!
//! Each vShard becomes one [`ReadSetEntry`] homed on that vShard. The commit
//! enlists that vShard, and its apply validates the entry there at the
//! transaction's snapshot.

use crate::types::{DatabaseId, TenantId, VShardId};

use super::conn_scope::with_scope;
use super::connection::SessionId;
use super::read_set::{EngineTag, ReadKey, ReadSetEntry};
use super::store::SessionStore;

/// The vShards one cross-shard read observed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardReads {
    /// The engine that served the read: `Graph` or `ClusterArray`.
    pub engine: EngineTag,
    pub tenant_id: TenantId,
    pub database_id: DatabaseId,
    /// The database-qualified collection the read scoped, or `None` when it
    /// read every collection.
    pub collection: Option<String>,
    /// Every vShard the read observed.
    pub shards: Vec<VShardId>,
}

/// Note a cross-shard read for the request now running. Outside a
/// connection scope there is no session to record it for, so it is dropped.
pub fn note(reads: ShardReads) {
    if reads.shards.is_empty() {
        return;
    }
    let mut pending = Some(reads);
    with_scope((), |scope| {
        if let Some(reads) = pending.take() {
            scope.pending_shard_reads.borrow_mut().push(reads);
        }
    });
}

/// Take every cross-shard read the request noted, oldest first.
pub fn take() -> Vec<ShardReads> {
    with_scope(Vec::new(), |scope| {
        std::mem::take(&mut *scope.pending_shard_reads.borrow_mut())
    })
}

/// Record the cross-shard reads the request noted into `session_id`'s
/// transaction read-set. Outside a transaction block the reads are dropped.
pub fn record_pending(sessions: &SessionStore, session_id: SessionId) {
    let pending = take();
    if pending.is_empty() || !sessions.is_in_transaction_block(session_id) {
        return;
    }
    for reads in pending {
        sessions.record_read_entries(session_id, homed_entries(reads));
    }
}

/// One predicate entry per observed vShard, homed there.
fn homed_entries(reads: ShardReads) -> Vec<ReadSetEntry> {
    let ShardReads {
        engine,
        tenant_id,
        database_id,
        collection,
        shards,
    } = reads;
    let collection = collection.unwrap_or_default();
    shards
        .into_iter()
        .map(|vshard| ReadSetEntry {
            engine,
            database_id,
            tenant_id,
            collection: collection.clone(),
            key: ReadKey::Predicate,
            // The read ran at the block's snapshot.
            observed_at: None,
            home: Some(vshard),
        })
        .collect()
}

#[cfg(test)]
#[path = "pending_shard_reads_tests.rs"]
mod tests;
