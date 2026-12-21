// SPDX-License-Identifier: BUSL-1.1

//! `TxClass` construction for a static write task slice (every write key
//! known upfront).

use crate::Error;
use crate::control::server::shared::session::read_set::ReadSetEntry;
use nodedb_cluster::calvin::types::{ReadWriteSet, TxClass};
use nodedb_physical::physical_plan::PhysicalPlan;
use nodedb_physical::physical_task::PhysicalTask;
use nodedb_types::{DatabaseId, TenantId};

use super::shared::{read_set_from, versioned_reads_from};
use super::write_keys::task_write_keys;

/// Build a **multi-vshard** `TxClass` from a static write task slice.
///
/// Extracts each write task's deterministic identity into the matching
/// `EngineKeySet` (document / vector surrogates, KV raw keys, graph-edge
/// pairs), constructs the `ReadWriteSet`, msgpack-encodes plans into `Vec<u8>`,
/// and calls `TxClass::new`. A write set that collapses to a single vshard is
/// rejected (`SingleVshardTxn`) — that shape indicates a misrouted multi-shard
/// dispatch. For the legitimate contended-single-vshard point-write path, use
/// [`build_single_vshard_tx_class`].
///
/// `reads` is the neutral session read-set captured during the transaction; it
/// is projected onto the `TxClass`'s routing/identity `read_set` (collection-
/// homed) so a txn that writes shard A but reads shard B enumerates B as a
/// participant, and onto `versioned_reads`, the set every participant's
/// apply validates at the transaction's snapshot ordinal. The caller sets
/// that ordinal on the class. Autocommit and pure-write paths pass an empty
/// slice, yielding an empty read_set and versioned_reads.
///
/// Returns `Err(SequencerUnavailable)` if msgpack encoding of plans fails.
pub fn build_static_tx_class(
    tasks: &[PhysicalTask],
    tenant_id: TenantId,
    reads: &[ReadSetEntry],
) -> crate::Result<TxClass> {
    build_static_tx_class_impl(tasks, tenant_id, reads, false)
}

/// Build a `TxClass` from a static write task slice that is permitted to resolve
/// to a **single vshard**.
///
/// Used only by the contended point-write routing path
/// (`route_write_to_calvin`): the write-admission gate returned
/// `RouteToCalvin` because a pending commit holds the write's
/// key, so the write must sequence through the deterministic scheduler to
/// serialize on the SAME shared per-vShard `LockManager`. Identical extraction
/// to [`build_static_tx_class`]; only the participant floor differs.
pub fn build_single_vshard_tx_class(
    tasks: &[PhysicalTask],
    tenant_id: TenantId,
    reads: &[ReadSetEntry],
) -> crate::Result<TxClass> {
    build_static_tx_class_impl(tasks, tenant_id, reads, true)
}

/// Shared body for the static builders. `allow_single_vshard` selects between
/// [`TxClass::new`] (multi-vshard, `>=2` floor) and
/// [`TxClass::new_single_vshard`] (single-vshard opt-in).
fn build_static_tx_class_impl(
    tasks: &[PhysicalTask],
    tenant_id: TenantId,
    reads: &[ReadSetEntry],
    allow_single_vshard: bool,
) -> crate::Result<TxClass> {
    let database_id = tasks
        .first()
        .map_or(DatabaseId::DEFAULT, |task| task.database_id);
    if tasks.iter().any(|task| task.database_id != database_id)
        || reads.iter().any(|read| read.database_id != database_id)
    {
        return Err(Error::BadRequest {
            detail: "Calvin transaction spans multiple databases".to_owned(),
        });
    }
    if tasks.iter().any(|task| task.tenant_id != tenant_id)
        || reads.iter().any(|read| read.tenant_id != tenant_id)
    {
        return Err(Error::BadRequest {
            detail: "Calvin transaction spans multiple tenants".to_owned(),
        });
    }
    // Every replica resolves a sequenced transaction on its own, and each
    // will accept other lines than its peers. A timeseries ingest resolves
    // to its rows on the submitting node, before it is sequenced.
    if let Some(task) = tasks
        .iter()
        .find(|task| crate::control::write_resolve::is_unresolved_ingest(&task.plan))
    {
        return Err(Error::Internal {
            detail: format!(
                "internal invariant break: a timeseries ingest on '{}' reached the Calvin \
                 sequencer unresolved; the submitter resolves it with `resolve_tasks_for_log`",
                task.plan.collection().unwrap_or("<unknown>")
            ),
        });
    }

    // One key set per engine and collection, ordered by collection. Every
    // write op is matched by name: an edge locks its pair and both node
    // pairs on both homes, a KV write its raw key, a CRDT document its id,
    // and a row write its surrogate.
    let write_sets = task_write_keys(tasks)?.into_key_sets();

    // Every read enters the read set, including a read of a collection the
    // transaction writes. Validation compares committed versions with the
    // snapshot, and a staged write moves no committed version, so the
    // transaction never conflicts with its own writes.
    let write_set = ReadWriteSet::new(write_sets);
    // Populate the routing/identity read_set from the session read-set so a
    // txn that writes shard A but reads shard B enumerates B as a participant.
    // An empty read set (autocommit / pure-write) yields an empty read_set.
    let read_set = read_set_from(reads)?;

    // Encode all plans as msgpack bytes.
    let plans: Vec<&PhysicalPlan> = tasks.iter().map(|t| &t.plan).collect();
    let plans_bytes = zerompk::to_msgpack_vec(&plans).map_err(|e| Error::Serialization {
        format: "msgpack".to_owned(),
        detail: format!("failed to encode PhysicalPlan vec for Calvin TxClass: {e}"),
    })?;

    // versioned_reads carries the validation set, populated from the same
    // session read-set the routing `read_set` above was built from.
    let versioned_reads = versioned_reads_from(reads);

    let result = if allow_single_vshard {
        TxClass::new_single_vshard_in_database(
            read_set,
            write_set,
            plans_bytes,
            tenant_id,
            database_id,
            None,
            versioned_reads,
        )
    } else {
        TxClass::new_in_database(
            read_set,
            write_set,
            plans_bytes,
            tenant_id,
            database_id,
            None,
            versioned_reads,
        )
    };
    result.map_err(|e| Error::BadRequest {
        detail: format!("invalid TxClass: {e}"),
    })
}

#[cfg(test)]
#[path = "static_builder_tests.rs"]
mod tests;
