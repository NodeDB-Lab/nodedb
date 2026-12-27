// SPDX-License-Identifier: BUSL-1.1

//! Footprints of the core's own ops and of cluster event reads.
//!
//! A meta op that drops, converts, purges or reindexes one named collection
//! keys that collection, and the graph of its tenant when it clears edges. A
//! drop also keys the CRDT state of its tenant.
//! A read of a named collection's size, hash chain or last values keys that
//! collection. A sync refusal keys its collection and its stream mark, as
//! the frame's ingest does. An aggregate op keys the aggregate and the
//! root collection of its chain, which the core's aggregate graph names. A transaction's
//! staging, resolve, savepoint and overlay drop key its overlay (see
//! `txn`). A list of a tenant's collections or aggregates is an unkeyed
//! read: a client's holds its own stream, internal work holds the core.
//! A committed redo keys what its install writes and reads, and a stream
//! marker keys what it declares for its content (see `redo`). A Calvin
//! slice is a core task. Every other meta op checkpoints, snapshots, purges or
//! installs across collections, so it is a core task. A sampler, a checkpoint
//! or a version purge keeps no client order, so it waits for the install
//! and holds no later task. A cancel and a redo stream page read touch no
//! state an install writes.

use nodedb_physical::physical_plan::{ClusterEventOp, DocumentOp, MetaOp};

use crate::types::{DatabaseId, TenantId};

use super::class::{Footprint, Scope};
use super::keys::{KeySet, read_of, write_of};
use super::redo::{RedoPlan, redo_footprint};
use super::txn::{drop_overlay_footprint, resolve_footprint, stage_write_footprint};

pub(super) fn meta_footprint(op: &MetaOp, scope: &Scope) -> Footprint {
    match op {
        MetaOp::Cancel { .. } | MetaOp::ReadRedoStreamPage { .. } => Footprint::Keys(Vec::new()),
        // A drop clears the collection's edges and its CRDT state with its
        // rows.
        MetaOp::UnregisterCollection {
            tenant_id, name, ..
        } => KeySet::new(scope)
            .requested(name)
            .graph_of(TenantId::new(*tenant_id))
            .crdt_tenant_of(TenantId::new(*tenant_id))
            .write(),
        MetaOp::TemporalPurgeEdgeStore {
            tenant_id,
            collection,
            ..
        } => KeySet::new(scope)
            .collection(collection)
            .graph_of(TenantId::new(*tenant_id))
            .write(),
        // An array op names the array bare, in the request's database.
        MetaOp::AlterArray { array_id, .. } | MetaOp::TemporalPurgeArray { array_id, .. } => {
            KeySet::new(scope).requested(array_id).write()
        }
        // A refresh wait names the aggregate's root source collection, and
        // folds the cut before it answers.
        MetaOp::ConvertCollection { collection, .. }
        | MetaOp::RebuildIndex { collection, .. }
        | MetaOp::TemporalPurgeDocumentStrict { collection, .. }
        | MetaOp::TemporalPurgeColumnar { collection, .. }
        | MetaOp::TemporalPurgeCrdt { collection, .. }
        | MetaOp::EnforceTimeseriesRetention { collection, .. }
        | MetaOp::AwaitContinuousAggregateRefresh { collection, .. } => write_of(collection, scope),
        // A definition's source is a collection or another aggregate. The
        // core's aggregate graph names the root a chain reads.
        MetaOp::RegisterContinuousAggregate { def } => {
            let db = DatabaseId::new(def.database_id);
            let root = scope
                .registry
                .aggregate_source_root(db, scope.tenant, &def.source);
            aggregate_write(root, db, &def.name, scope)
        }
        MetaOp::UnregisterContinuousAggregate { name } => {
            let root = scope.registry.aggregate_root(scope.db, scope.tenant, name);
            aggregate_write(root, scope.db, name, scope)
        }
        // A watermark read reads the aggregate's state, which its root's
        // flushes fold into.
        MetaOp::QueryAggregateWatermark { aggregate_name } => {
            match scope
                .registry
                .aggregate_root(scope.db, scope.tenant, aggregate_name)
            {
                Some(root) => KeySet::new(scope)
                    .stored(&root)
                    .named_in(scope.db, aggregate_name)
                    .read(),
                None => scope.whole_database(),
            }
        }
        MetaOp::QueryCollectionSize { name, .. } => KeySet::new(scope).requested(name).read(),
        // A sync refusal writes its collection's stream mark, as an ingest
        // of the frame does.
        MetaOp::SyncRefuse {
            collection,
            provenance,
            ..
        } => KeySet::new(scope)
            .collection(collection)
            .sync(Some(provenance))
            .write(),
        MetaOp::VerifyHashChain { collection }
        | MetaOp::QueryLastValues { collection, .. }
        | MetaOp::QueryLastValue { collection, .. } => read_of(collection, scope),
        MetaOp::StageWrite { plan, .. } => stage_write_footprint(plan, scope),
        MetaOp::StageSourcePage { txn_id, .. } => KeySet::new(scope).txn_overlay(*txn_id).write(),
        MetaOp::ClassifyStagedWrite {
            txn_id,
            op,
            stage_direct,
            ..
        } => {
            let keys = match staged_classify_target(op) {
                Some(target) => KeySet::new(scope).collection(target),
                None => KeySet::new(scope),
            }
            .txn_overlay(*txn_id);
            if *stage_direct {
                keys.write()
            } else {
                keys.read()
            }
        }
        MetaOp::ResolveTxnPart { txn_id, plans, .. } => resolve_footprint(*txn_id, plans, scope),
        MetaOp::DropTxnOverlay { txn_id } => drop_overlay_footprint(*txn_id, scope),
        MetaOp::MarkSavepoint { txn_id, .. } | MetaOp::RollbackToSavepoint { txn_id, .. } => {
            KeySet::new(scope).txn_overlay(*txn_id).read()
        }
        MetaOp::WalAppend { .. }
        | MetaOp::TransactionBatch { .. }
        | MetaOp::CreateSnapshot
        | MetaOp::Compact
        | MetaOp::InstallAggregateImage { .. }
        | MetaOp::CreateTenantSnapshot { .. }
        | MetaOp::RestoreTenantSnapshot { .. }
        | MetaOp::PurgeDepartedVShards { .. }
        | MetaOp::PurgeTenant { .. }
        | MetaOp::UnregisterMaterializedView { .. }
        | MetaOp::ApplyContinuousAggRetention { .. }
        | MetaOp::CalvinExecuteStatic { .. }
        | MetaOp::CalvinStagePart { .. }
        | MetaOp::CalvinStageFinish { .. }
        | MetaOp::CalvinExecutePassive { .. }
        | MetaOp::CalvinExecuteActive { .. }
        | MetaOp::PutSynonymGroup { .. }
        | MetaOp::DeleteSynonymGroup { .. }
        | MetaOp::SetCustomCrsSet { .. }
        | MetaOp::CalvinDrop { .. }
        | MetaOp::CalvinResolve { .. }
        // A committed Calvin slice also ends its staged state.
        | MetaOp::ApplyTransactionRedo { calvin: Some(_), .. }
        | MetaOp::RestoreRedo(_) => Footprint::Core,
        MetaOp::ApplyTransactionRedo {
            redo,
            collections,
            sum_targets,
            calvin: None,
            reads,
            ..
        } => redo_footprint(
            &RedoPlan {
                redo,
                collections,
                sum_targets,
                reads,
            },
            scope,
        ),
        // A read of a tenant's collections or aggregates keeps its order
        // against later tasks of its own stream. A client's read holds its
        // own connection's later tasks. Internal work holds every later task.
        MetaOp::ListTenantCollections { .. }
        | MetaOp::ListContinuousAggregates
        | MetaOp::ContinuousAggregatesRegistered => scope.unkeyed_read(),
        // Work with no client order to keep, each correct after any later
        // write:
        // - the storage, graph and expiry samplers, each sent only by its
        //   Control-Plane pass, read gauges and due keys.
        // - a checkpoint publishes at least the state its stamps name, and a
        //   later write's effects are noted applied before any stamp names
        //   them.
        // - a purge below a horizon removes only versions ended below it,
        //   and a later write ends a version at an ordinal above it.
        MetaOp::KvDueExpiries { .. }
        | MetaOp::RefreshGraphCount { .. }
        | MetaOp::QueryStorageBytes { .. }
        | MetaOp::Checkpoint
        | MetaOp::PurgeVersionsBelow { .. } => Footprint::Background,
    }
}

fn staged_classify_target(op: &DocumentOp) -> Option<&nodedb_types::QualifiedCollection> {
    match op {
        DocumentOp::Merge {
            target_collection, ..
        }
        | DocumentOp::UpdateFromJoin {
            target_collection, ..
        } => Some(target_collection),
        _ => None,
    }
}

/// A write of the aggregate `name` of database `db` and of `root`, the
/// root collection its chain reads. A chain the core cannot resolve is a
/// task of the whole database `db`.
fn aggregate_write(root: Option<String>, db: DatabaseId, name: &str, scope: &Scope) -> Footprint {
    match root {
        Some(root) => KeySet::new(scope).stored(&root).named_in(db, name).write(),
        None => scope.whole_database_of(db),
    }
}

/// A cluster event read of one database's binds or streams is a task of
/// that whole database. A tenant mark or metadata wait spans databases, so
/// it is an unkeyed read of its stream.
pub(super) fn cluster_event_footprint(op: &ClusterEventOp, scope: &Scope) -> Footprint {
    match op {
        ClusterEventOp::ConsumeStream { database_id, .. }
        | ClusterEventOp::SurrogateBinds { database_id, .. }
        | ClusterEventOp::SurrogateHolders { database_id, .. } => {
            scope.whole_database_of(*database_id)
        }
        ClusterEventOp::TenantWriteMarks { .. } | ClusterEventOp::MetadataApplied { .. } => {
            scope.unkeyed_read()
        }
    }
}

#[cfg(test)]
#[path = "meta_tests.rs"]
mod tests;
