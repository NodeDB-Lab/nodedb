// SPDX-License-Identifier: BUSL-1.1

//! Commit restored units as Calvin transactions.
//!
//! A RESTORE re-issues its rows and edge versions in the Calvin sequence, the
//! one ordering domain every other write of them takes. Each batch is a
//! `MetaOp::RestoreRedo` plan. Its transaction locks the rows and edges it
//! writes, as their live writers lock them. Its resolve appends them to the
//! transaction's redo record, each edge version applied at the transaction's
//! ordinal, so a TRUNCATE sequenced before the RESTORE leaves them visible
//! and one sequenced after it hides them. Restored node labels go to each
//! node's home, every label version at its system time. Every replica binds
//! the batch's
//! identities, installs the record as a RESTORE, and raises the tenant's
//! restore mark under the restore's id. The call returns once the
//! transaction committed.

use std::collections::{BTreeMap, HashSet};

use nodedb_physical::physical_plan::{MetaOp, PhysicalPlan, RestoredIdentity, RestoredRedo};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

use crate::control::planner::calvin::submit::submit_calvin_routed;
use crate::control::planner::calvin::tx_class::build_single_vshard_tx_class;
use crate::control::state::SharedState;
use crate::control::surrogate::CarriedIdentity;
use crate::types::{DatabaseId, TenantId, VShardId};
use crate::wal::RedoRecord;

use super::super::target::RestoreMark;
use super::labels::{HomedLabels, label_weight};
use super::units::{CollectionEdges, CollectionUnits, EdgeUnit, RowUnit};

/// Most sub-records or edge versions one restore batch carries.
const MAX_UNITS_PER_BATCH: usize = 512;

/// Most encoded bytes one restore batch carries. A single unit larger than
/// this still commits, alone in its own batch.
const MAX_BYTES_PER_BATCH: usize = 4 * 1024 * 1024;

/// The (collection, key) identities one plan already carries.
type SeenIdentities = HashSet<(String, Vec<u8>)>;

/// Split `units` into batch-sized groups, in order. A unit never splits.
/// `weight` names a unit's count toward [`MAX_UNITS_PER_BATCH`] and its
/// encoded size.
pub(super) fn batch_units<T>(units: Vec<T>, weight: impl Fn(&T) -> (usize, usize)) -> Vec<Vec<T>> {
    let mut batches = Vec::new();
    let mut current: Vec<T> = Vec::new();
    let (mut count, mut bytes) = (0usize, 0usize);
    for unit in units {
        let (unit_count, unit_bytes) = weight(&unit);
        if !current.is_empty()
            && (count + unit_count > MAX_UNITS_PER_BATCH
                || bytes + unit_bytes > MAX_BYTES_PER_BATCH)
        {
            batches.push(std::mem::take(&mut current));
            (count, bytes) = (0, 0);
        }
        count += unit_count;
        bytes += unit_bytes;
        current.push(unit);
    }
    if !current.is_empty() {
        batches.push(current);
    }
    batches
}

/// The identities of `carried`, each once, in order.
fn push_identities(
    out: &mut Vec<RestoredIdentity>,
    seen: &mut SeenIdentities,
    carried: Vec<CarriedIdentity>,
) {
    for identity in carried {
        if seen.insert((identity.collection.clone(), identity.pk_bytes.clone())) {
            out.push(RestoredIdentity {
                collection: identity.collection,
                pk_bytes: identity.pk_bytes,
                surrogate: identity.surrogate.as_u32(),
            });
        }
    }
}

/// One batch of rows of the collection stored as `stored`, on `vshard_id`,
/// of a RESTORE whose cut is `restore_cut`.
fn row_batch(
    stored: &str,
    vshard_id: VShardId,
    batch: Vec<RowUnit>,
    restore_cut: i64,
) -> crate::Result<RestoredRedo> {
    let mut ops = Vec::new();
    let mut row_changes = Vec::new();
    let mut rows = Vec::new();
    let mut kv_keys = Vec::new();
    let mut columnar_keys = Vec::new();
    let mut vector_rows = Vec::new();
    let mut synced_text = Vec::new();
    let mut timeseries: Vec<String> = Vec::new();
    let mut identities = Vec::new();
    let mut seen = HashSet::new();
    for unit in batch {
        ops.extend(unit.ops);
        row_changes.extend(unit.changes);
        rows.extend(unit.rows);
        kv_keys.extend(unit.kv_keys);
        columnar_keys.extend(unit.columnar_keys);
        vector_rows.extend(unit.vector_rows);
        synced_text.extend(unit.synced_text);
        for collection in unit.timeseries {
            if !timeseries.contains(&collection) {
                timeseries.push(collection);
            }
        }
        push_identities(&mut identities, &mut seen, unit.identities);
    }
    let rows_redo = RedoRecord {
        version: 1,
        ops,
        calvin_stamp: None,
        cross_shard_applied: None,
        row_sources: Vec::new(),
        publishes: Vec::new(),
        row_changes,
        // A restored row was judged when it was first written.
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    }
    .to_bytes()?;
    Ok(RestoredRedo {
        vshard: vshard_id.as_u32(),
        rows_redo,
        rows,
        kv_keys,
        edges: Vec::new(),
        node_labels: Vec::new(),
        arrays: Vec::new(),
        columnar_keys,
        vector_rows,
        synced_text,
        timeseries,
        collections: vec![stored.to_string()],
        identities,
        restore_cut,
    })
}

/// One batch of edges of the collection stored as `stored`, as one plan per
/// home: every version of each edge on every home it lives on, in order.
fn edge_batch(stored: &str, batch: Vec<EdgeUnit>, restore_cut: i64) -> Vec<RestoredRedo> {
    let mut homes: BTreeMap<VShardId, (RestoredRedo, SeenIdentities)> = BTreeMap::new();
    for unit in batch {
        for home in unit.homes.iter() {
            let (plan, seen) = homes.entry(home).or_insert_with(|| {
                (
                    RestoredRedo {
                        vshard: home.as_u32(),
                        rows_redo: Vec::new(),
                        rows: Vec::new(),
                        kv_keys: Vec::new(),
                        edges: Vec::new(),
                        node_labels: Vec::new(),
                        arrays: Vec::new(),
                        columnar_keys: Vec::new(),
                        vector_rows: Vec::new(),
                        synced_text: Vec::new(),
                        timeseries: Vec::new(),
                        collections: vec![stored.to_string()],
                        identities: Vec::new(),
                        restore_cut,
                    },
                    HashSet::new(),
                )
            });
            plan.edges.extend(unit.versions.iter().cloned());
            push_identities(&mut plan.identities, seen, unit.identities.clone());
        }
    }
    homes.into_values().map(|(plan, _)| plan).collect()
}

/// Commit `plans` as one Calvin transaction of the re-issue `restore`, and wait
/// until it committed.
pub(super) async fn commit_batch(
    state: &SharedState,
    tenant_id: TenantId,
    database_id: DatabaseId,
    restore: RestoreMark,
    plans: Vec<RestoredRedo>,
) -> crate::Result<()> {
    let tasks: Vec<PhysicalTask> = plans
        .into_iter()
        .map(|plan| PhysicalTask {
            tenant_id,
            vshard_id: VShardId::new(plan.vshard),
            database_id,
            plan: PhysicalPlan::Meta(MetaOp::RestoreRedo(Box::new(plan))),
            post_set_op: PostSetOp::None,
            txn_id: None,
        })
        .collect();
    let mut tx_class = build_single_vshard_tx_class(&tasks, tenant_id, &[])?;
    // Every replica installs the rows as restored: AFTER triggers fired when
    // the rows were first written, and do not fire again.
    tx_class.set_event_source(restore.event_source.wal_code());
    tx_class.set_restore_id(restore.id);
    if let Some(response) = submit_calvin_routed(state, tx_class).await? {
        crate::control::local_dispatch::reject_data_plane_error(&response)?;
    }
    Ok(())
}

/// A machinery failure with the restore's context. A classified error keeps
/// its class.
pub(super) fn in_context(e: crate::Error, what: &str) -> crate::Error {
    if crate::error_classify::is_unclassified_failure(&e) {
        crate::Error::Internal {
            detail: format!("restore: re-issuing {what} failed: {e}"),
        }
    } else {
        e
    }
}

/// Commit every row unit of `units` in order, marked under `restore`.
/// Returns the transactions committed.
pub(super) async fn commit_collection(
    state: &SharedState,
    tenant_id: TenantId,
    restore: RestoreMark,
    units: CollectionUnits,
) -> crate::Result<usize> {
    let CollectionUnits {
        database_id,
        collection,
        vshard_id,
        units,
    } = units;
    let stored = nodedb_types::QualifiedCollection::new(database_id, &collection);
    let mut transactions = 0usize;
    for batch in batch_units(units, |unit| (unit.ops.len(), unit.byte_len())) {
        let plan = row_batch(stored.as_str(), vshard_id, batch, restore.cut)?;
        super::super::durable::log_reissue_step(
            state,
            "redo",
            stored.as_str(),
            vshard_id,
            plan.rows.len()
                + plan.kv_keys.len()
                + plan.columnar_keys.len()
                + plan.vector_rows.len()
                + plan.timeseries.len(),
        );
        commit_batch(state, tenant_id, database_id, restore, vec![plan])
            .await
            .map_err(|e| {
                in_context(
                    e,
                    &format!("rows of '{collection}' to vShard {}", vshard_id.as_u32()),
                )
            })?;
        transactions += 1;
    }
    Ok(transactions)
}

/// Commit every edge version of `edges` in order, marked under
/// `restore`. Each transaction writes a batch of versions on every home
/// they live on, so an error never leaves a version on one home only.
/// Returns the transactions committed.
pub(super) async fn commit_edges(
    state: &SharedState,
    tenant_id: TenantId,
    restore: RestoreMark,
    edges: CollectionEdges,
) -> crate::Result<usize> {
    let CollectionEdges {
        database_id,
        collection,
        units,
    } = edges;
    let stored = nodedb_types::QualifiedCollection::new(database_id, &collection);
    let mut transactions = 0usize;
    for batch in batch_units(units, |unit| (unit.versions.len(), unit.byte_len())) {
        let versions = batch.iter().map(|unit| unit.versions.len()).sum();
        let plans = edge_batch(stored.as_str(), batch, restore.cut);
        if let Some(first) = plans.first() {
            super::super::durable::log_reissue_step(
                state,
                "edges",
                stored.as_str(),
                VShardId::new(first.vshard),
                versions,
            );
        }
        commit_batch(state, tenant_id, database_id, restore, plans)
            .await
            .map_err(|e| in_context(e, &format!("edges of '{collection}'")))?;
        transactions += 1;
    }
    Ok(transactions)
}

/// Commit every restored node of `homed` in `database_id`, marked under
/// `restore`: one batch of a home's nodes per transaction. Returns the
/// transactions committed.
pub(super) async fn commit_labels(
    state: &SharedState,
    tenant_id: TenantId,
    database_id: DatabaseId,
    restore: RestoreMark,
    homed: HomedLabels,
) -> crate::Result<usize> {
    let mut transactions = 0usize;
    for (vshard_id, nodes) in homed {
        for batch in batch_units(nodes, label_weight) {
            super::super::durable::log_reissue_step(
                state,
                "node labels",
                "",
                vshard_id,
                batch.len(),
            );
            let plan = RestoredRedo {
                vshard: vshard_id.as_u32(),
                rows_redo: Vec::new(),
                rows: Vec::new(),
                kv_keys: Vec::new(),
                edges: Vec::new(),
                node_labels: batch,
                arrays: Vec::new(),
                columnar_keys: Vec::new(),
                vector_rows: Vec::new(),
                synced_text: Vec::new(),
                timeseries: Vec::new(),
                collections: Vec::new(),
                identities: Vec::new(),
                restore_cut: restore.cut,
            };
            commit_batch(state, tenant_id, database_id, restore, vec![plan])
                .await
                .map_err(|e| {
                    in_context(e, &format!("node labels to vShard {}", vshard_id.as_u32()))
                })?;
            transactions += 1;
        }
    }
    Ok(transactions)
}

#[cfg(test)]
#[path = "commit_tests.rs"]
mod tests;
