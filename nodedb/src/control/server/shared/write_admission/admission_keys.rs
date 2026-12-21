// SPDX-License-Identifier: BUSL-1.1

//! The lock keys the write-admission gate takes for one write.
//!
//! The keys come from the Calvin write-key extraction and its lock-request
//! expansion. An autocommit write therefore takes the keys a Calvin
//! transaction of the same plan takes:
//!
//! - A row write locks each row `Exclusive` and its collection `Intent`.
//! - A collection-wide write locks its collection `Exclusive`: a predicate
//!   or bulk write, INSERT…SELECT, a truncate, a columnar update or delete,
//!   an array write, a KV predicate write, and a CRDT snapshot import.
//! - A document write that claims a UNIQUE value locks that value
//!   `Exclusive`.
//! - A document write locks each materialized-sum target row it folds on
//!   its own vShard `Exclusive`.
//!
//! An append differs from its Calvin keys: a timeseries ingest or a columnar
//! insert locks the rows it names `Exclusive` and its collection `Intent`.
//!
//! - Two appends never contend at the gate. The data-group log orders them,
//!   alike on every replica.
//! - Every Calvin writer of a columnar or timeseries collection locks it
//!   `Exclusive`. So an append still orders against each Calvin writer.
//!
//! Every Calvin writer of a `HASH_CHAIN` collection locks it `Exclusive`
//! (`planner::calvin::submit::chain_heads`). A gated insert announces the
//! collection `Intent`, so it never moves the chain head between a Calvin
//! slice's stage and its install.
//! - A contended append waits and never routes. The data-group log already
//!   orders appends, so routing one to Calvin gains nothing.
//!
//! A write no Calvin transaction sequences still takes keys:
//!
//! - A resolved write locks the rows it names, as a row write does.
//! - A CRDT sync delta locks its document's id key, as a CRDT row write does.
//! - A text or spatial index write locks its collection `Intent`.
//! - A sync refusal locks its collection `Intent`. It writes no row.
//! - A transaction batch takes the keys of every plan it carries.
//! - Any other write locks every collection it writes `Exclusive`.
//!
//! Every write that takes a key also takes the vShard key `Intent`
//! ([`vshard_key`]). A pending Calvin transaction that read the vShard whole
//! holds that key `Shared` from its lock grant until its install. So no
//! gated write lands between that transaction's validation and its install.
//! Gated writes hold the key together.

use std::collections::BTreeMap;

use nodedb_cluster::calvin::types::EngineKeySet;
use nodedb_physical::physical_plan::{
    ColumnarOp, CrdtOp, DocumentOp, KvOp, MetaOp, PhysicalPlan, TimeseriesOp, VectorOp,
};

use crate::control::cluster::calvin::scheduler::driver::helpers::{
    expand_write_key_sets, vshard_key,
};
use crate::control::cluster::calvin::scheduler::lock_manager::{LockKey, LockMode};
use crate::control::planner::calvin::submit::sum_target_rows::catalog_sum_target_sets;
use crate::control::planner::calvin::submit::unique_claims::catalog_unique_claim_sets;
use crate::control::planner::calvin::tx_class::write_keys::{WriteKeys, add_plan_write_keys};
use crate::control::planner::calvin::write_class::is_write_plan;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};
use nodedb_physical::physical_plan::written_collections;

/// The moded lock request of one write.
#[derive(Debug, Default)]
pub(crate) struct AdmissionKeys {
    /// Every key the write holds, each in its mode.
    pub keys: BTreeMap<LockKey, LockMode>,
    /// Whether a contended write routes to the scheduler. A write a Calvin
    /// transaction cannot sequence, and an append, waits instead.
    pub sequenced: bool,
}

/// The lock request of `plan`, a write-class plan of `tenant_id` in
/// `database_id` that no Calvin scheduler applies.
pub(crate) fn plan_admission_keys(
    shared: &SharedState,
    tenant_id: TenantId,
    database_id: DatabaseId,
    plan: &PhysicalPlan,
) -> crate::Result<AdmissionKeys> {
    let (mut sets, sequenced) = plan_key_sets(plan)?;
    if sequenced {
        // A claim the plan does not carry locks the collection whole. The
        // expansion merges each key's modes, so the strongest mode wins.
        sets.extend(catalog_unique_claim_sets(
            shared,
            database_id,
            tenant_id.as_u64(),
            std::slice::from_ref(plan),
        )?);
    }
    // The target rows its install folds on this vShard, which a Calvin
    // transaction of the same plan locks too. A Calvin slice judges its folds
    // at its stage, so no fold lands on those rows before its install.
    sets.extend(catalog_sum_target_sets(
        shared,
        database_id,
        tenant_id.as_u64(),
        std::slice::from_ref(plan),
    )?);
    Ok(AdmissionKeys {
        keys: with_vshard_intent(expand_write_key_sets(&sets)),
        sequenced,
    })
}

/// The lock request of a write that names only whole `collections`, each
/// locked `Exclusive`, and the vShard key `Intent`. A committed session
/// transaction's redo and a synced array op take it.
///
/// A redo validates its own reads at its install. The vShard key orders it
/// after every pending transaction that read the vShard whole, so the redo
/// never lands between that transaction's validation and its install.
pub(crate) fn collection_admission_keys(collections: &[String]) -> AdmissionKeys {
    let mut keys = WriteKeys::default();
    for collection in collections {
        keys.whole_collection(collection);
    }
    let mut keys = expand_write_key_sets(&keys.into_key_sets());
    keys.insert(vshard_key(), LockMode::Intent);
    AdmissionKeys {
        keys,
        sequenced: false,
    }
}

/// `keys` with the vShard key `Intent` added, when the write takes any key.
/// A write that takes no key passes the gate unlocked.
fn with_vshard_intent(mut keys: BTreeMap<LockKey, LockMode>) -> BTreeMap<LockKey, LockMode> {
    if !keys.is_empty() {
        keys.entry(vshard_key())
            .and_modify(|mode| *mode = mode.merge(LockMode::Intent))
            .or_insert(LockMode::Intent);
    }
    keys
}

/// A Calvin-scheduled apply: the scheduler acquired its locks.
pub(super) fn is_calvin_apply(plan: &PhysicalPlan) -> bool {
    matches!(
        plan,
        PhysicalPlan::Meta(
            MetaOp::CalvinExecuteStatic { .. }
                | MetaOp::CalvinStagePart { .. }
                | MetaOp::CalvinStageFinish { .. }
                | MetaOp::CalvinExecutePassive { .. }
                | MetaOp::CalvinExecuteActive { .. }
                | MetaOp::CalvinDrop { .. }
                | MetaOp::CalvinResolve { .. }
        )
    )
}

/// The write key sets of `plan`, and whether it routes to the scheduler
/// when contended.
fn plan_key_sets(plan: &PhysicalPlan) -> crate::Result<(Vec<EngineKeySet>, bool)> {
    let mut keys = WriteKeys::default();
    match plan {
        // An append: its rows, and its collection `Intent` (see the module
        // docs). A timeseries row has no surrogate: its series names it.
        PhysicalPlan::Timeseries(TimeseriesOp::Ingest { collection, .. }) => {
            keys.rows(collection.as_str(), []);
        }
        PhysicalPlan::Columnar(ColumnarOp::Insert {
            collection,
            surrogates,
            ..
        }) => keys.rows(
            collection.as_str(),
            surrogates.iter().map(|surrogate| surrogate.as_u32()),
        ),
        // A sync refusal writes no row. Its collection `Intent` orders it as
        // an append of its stream orders.
        PhysicalPlan::Meta(MetaOp::SyncRefuse { collection, .. }) => {
            keys.rows(collection.as_str(), []);
        }
        PhysicalPlan::Meta(MetaOp::TransactionBatch { plans, .. }) => {
            let mut sets = Vec::new();
            for inner in plans.iter().filter(|inner| is_write_plan(inner)) {
                sets.extend(plan_key_sets(inner)?.0);
            }
            return Ok((sets, false));
        }
        // An index write of rows its collection stores. No Calvin
        // transaction writes the index alone, so the collection key orders
        // it against a collection-wide writer.
        PhysicalPlan::Text(_) | PhysicalPlan::Spatial(_) => {
            for collection in written_collections(std::slice::from_ref(plan)) {
                keys.rows(&collection, []);
            }
        }
        PhysicalPlan::Document(_)
        | PhysicalPlan::Kv(_)
        | PhysicalPlan::Vector(_)
        | PhysicalPlan::Graph(_)
        | PhysicalPlan::Timeseries(_)
        | PhysicalPlan::Columnar(_)
        | PhysicalPlan::Crdt(_)
        | PhysicalPlan::Array(_)
        | PhysicalPlan::Meta(_)
        | PhysicalPlan::Query(_)
        | PhysicalPlan::ClusterArray(_)
        | PhysicalPlan::ClusterEvent(_) => {
            if is_write_plan(plan) && add_plan_write_keys(&mut keys, plan).is_ok() {
                return Ok((keys.into_key_sets(), true));
            }
            // The extraction refuses a write no Calvin transaction can
            // sequence. The keys it added before refusing stay: they
            // over-lock and never under-lock.
            unsequenced_keys(&mut keys, plan);
        }
    }
    Ok((keys.into_key_sets(), false))
}

/// Add the keys of a write no Calvin transaction sequences: the rows a
/// resolved write names, or every collection the write names, whole.
fn unsequenced_keys(keys: &mut WriteKeys, plan: &PhysicalPlan) {
    match plan {
        PhysicalPlan::Document(DocumentOp::ResolvedWrite { mutations, .. }) => {
            for mutation in mutations {
                let collection = mutation.collection().as_str();
                keys.rows(collection, [mutation.surrogate().as_u32()]);
                keys.row_id(collection, mutation.document_id());
            }
        }
        PhysicalPlan::Kv(KvOp::ResolvedWrite { mutations, .. }) => {
            for mutation in mutations {
                keys.kv_keys(mutation.collection().as_str(), [mutation.key().to_vec()]);
            }
        }
        PhysicalPlan::Vector(VectorOp::ResolvedDirectWrite {
            collection,
            mutations,
            ..
        }) => keys.vector_rows(
            collection.as_str(),
            mutations
                .iter()
                .map(|mutation| mutation.surrogate().as_u32()),
        ),
        // A sync delta locks its document's id key, the key every Calvin
        // writer of the document holds from its grant to its install.
        PhysicalPlan::Crdt(
            CrdtOp::Apply {
                collection,
                document_id,
                ..
            }
            | CrdtOp::ApplyAuthenticated {
                collection,
                document_id,
                ..
            },
        ) => keys.row_id(collection.as_str(), document_id),
        PhysicalPlan::Document(_)
        | PhysicalPlan::Kv(_)
        | PhysicalPlan::Vector(_)
        | PhysicalPlan::Graph(_)
        | PhysicalPlan::Timeseries(_)
        | PhysicalPlan::Columnar(_)
        | PhysicalPlan::Crdt(_)
        | PhysicalPlan::Array(_)
        | PhysicalPlan::Meta(_)
        | PhysicalPlan::Text(_)
        | PhysicalPlan::Spatial(_)
        | PhysicalPlan::Query(_)
        | PhysicalPlan::ClusterArray(_)
        | PhysicalPlan::ClusterEvent(_) => {
            for collection in written_collections(std::slice::from_ref(plan)) {
                keys.whole_collection(&collection);
            }
        }
    }
}

#[cfg(test)]
#[path = "admission_keys_tests.rs"]
mod tests;
