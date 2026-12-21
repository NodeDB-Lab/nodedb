// SPDX-License-Identifier: BUSL-1.1

//! Async post-apply for vector-index catalog entries.
//!
//! `PutVectorIndexParams` appends this node's `VectorParams` redo record and
//! installs the committed parameters on every core. `DeleteVectorIndexParams`
//! appends and fsyncs the drop record, then dispatches `VectorOp::DropIndex`.
//! Both run on every node, so a follower builds and tears down the index it
//! serves instead of learning about it at its next boot.
//!
//! ## Two plans install one row
//!
//! `VectorOp::SetParams` writes the build config a core uses when it first
//! materializes the index, and `execute_set_vector_params` refuses a core
//! whose index already materialized. `VectorOp::Rebuild` is the reverse: it
//! reshapes a materialized index in place and reports `NotFound` on a core
//! that has none. Each core must accept one of the two, so `Rebuild` follows
//! `SetParams` wherever `SetParams` was refused. A core that accepted neither
//! is the one this module reports.
//!
//! `Rebuild` reshapes the HNSW graph only. A quantization change against a
//! materialized index therefore lands in the catalog row and reaches the cores
//! at the next boot seed, which runs against unmaterialized state.
//!
//! The catalog row is already committed, so a core that refuses the change is
//! not an error to the caller. Every failed stage files a `Capture` instead,
//! because a node silently missing an index is the defect this module exists
//! to stop. The one error is a shutdown that ends a core wait early: the
//! applier then keeps the owed post-apply marker.

use std::sync::Arc;

use tokio::sync::oneshot;

use crate::bridge::envelope::PhysicalPlan;
use crate::control::server::dispatch_utils::{MintedRecords, RecordOwner, SentRecords};
use crate::control::state::SharedState;
use crate::types::{DatabaseId, Lsn, TenantId};
use nodedb_types::StoredVectorIndexParams;

use super::core_fanout::{
    CoreFanout, DISPATCH_TIMEOUT, FanoutAnswers, fan_out, send_to_every_core,
};
use super::detached::until_shutdown;
use super::vector_plans::{drop_index_plan, rebuild_plan, set_params_plan};

/// The longest a parameter install waits for its cores to answer: the
/// `SetParams` dispatch deadline, then the reshape's. Its record's window
/// closes within this of its open.
pub(crate) fn longest_core_wait() -> std::time::Duration {
    DISPATCH_TIMEOUT.saturating_mul(2)
}

/// One vector index, named the way every stage below reports it.
struct IndexTarget<'a> {
    database_id: u64,
    tenant_id: u64,
    collection: &'a str,
    field_name: &'a str,
}

impl<'a> IndexTarget<'a> {
    fn of(entry: &'a StoredVectorIndexParams) -> Self {
        Self {
            database_id: entry.database_id,
            tenant_id: entry.tenant_id,
            collection: &entry.collection,
            field_name: &entry.field_name,
        }
    }
}

/// Where a parameter install stands when a core outlives the dispatch
/// deadline.
enum PutStage {
    /// Some cores have not answered `SetParams` yet.
    SetParams(FanoutAnswers),
    /// Every core answered `SetParams`. `refused` took the reshape instead,
    /// and some cores have not answered it yet.
    Rebuild {
        refused: Vec<usize>,
        rebuild: FanoutAnswers,
    },
}

/// Install one vector index's build parameters on this node: append the redo
/// record, then bring every core to the committed parameters.
///
/// The install owns its record's outcome-floor window, so it runs in a task
/// the caller does not own: a caller dropped mid-install leaves the task to
/// close the window. The call returns once every core answered or the
/// dispatch deadline passed. Cores still working then are waited for by the
/// task.
///
/// # Errors
///
/// The node shut down before the cores answered, or the install task ended.
/// The applier then keeps the owed post-apply marker, and boot delivers the
/// entry again.
pub async fn put_async(
    entry: StoredVectorIndexParams,
    shared: Arc<SharedState>,
) -> crate::Result<()> {
    let stamp = crate::wal::manager::effect_stamp::effect_stamp();
    let (ready_tx, ready_rx) = oneshot::channel();
    tokio::spawn(crate::wal::manager::effect_stamp::with_effect_stamp(
        stamp,
        install_params(entry, shared, ready_tx),
    ));
    ready_rx
        .await
        .unwrap_or_else(|_| Err(unreported("install")))
}

/// The error for a task that ended without reporting.
fn unreported(what: &str) -> crate::Error {
    crate::Error::Internal {
        detail: format!("the vector index {what} task ended before it reported"),
    }
}

/// The error for a wait that shutdown ended before the caller could move on.
fn shut_down(what: &str, target: &IndexTarget<'_>) -> crate::Error {
    crate::Error::Internal {
        detail: format!(
            "the node shut down before every core answered the vector index {what} on \
             '{}' field '{}'",
            target.collection, target.field_name
        ),
    }
}

async fn install_params(
    entry: StoredVectorIndexParams,
    shared: Arc<SharedState>,
    ready: oneshot::Sender<crate::Result<()>>,
) {
    let target = IndexTarget::of(&entry);
    let plan = set_params_plan(&entry);

    // The record makes this node's log self-sufficient: replay rebuilds the
    // index from it in LSN order alongside the vector writes around it. Its
    // outcome-floor window closes once every core gave its final answer.
    let minted = MintedRecords::open(&shared.outcome_floor);
    if let Err(error) = append_redo(&shared, &target, &plan, &minted) {
        report(&error, "set_params_wal_append", &target);
    }

    // The cores hold the record from the enqueue. It closes from their
    // answers, and an aborted task holds it.
    let sent = send_to_every_core(&shared, &fanout(&target), &plan);
    let minted = SentRecords::sent(minted);
    // Both dispatch deadlines run under the shutdown race. A shutdown drops
    // the window, which holds its records.
    let first = async {
        let set_params = sent.answers(&fanout(&target)).await;
        if !set_params.pending.is_empty() {
            return Err(PutStage::SetParams(set_params));
        }
        let refused = set_params.refused;
        if refused.is_empty() {
            return Ok((refused, Vec::new()));
        }
        // Every refused core already holds a materialized index, which only
        // the in-place reshape reaches. A core that took `SetParams` answers
        // this with `NotFound` and stays on the parameters it accepted.
        let rebuild = fan_out(&shared, &fanout(&target), &rebuild_plan(&entry)).await;
        if rebuild.pending.is_empty() {
            Ok((refused, rebuild.refused))
        } else {
            Err(PutStage::Rebuild { refused, rebuild })
        }
    };
    let stage = match until_shutdown(shared.shutdown.subscribe(), first).await {
        None => {
            // The caller can be gone.
            let _ = ready.send(Err(shut_down("install", &target)));
            return;
        }
        Some(Ok((refused, reshaped))) => {
            close_put(&target, refused, reshaped, minted);
            // The caller can be gone. The install completes either way.
            let _ = ready.send(Ok(()));
            return;
        }
        Some(Err(stage)) => stage,
    };
    // Cores outlived the dispatch deadline. The caller moves on while this
    // task waits for their final answers.
    let _ = ready.send(Ok(()));
    let reshape_unsent = matches!(stage, PutStage::SetParams(_));
    let rest = finish_put(&shared, &entry, stage, minted);
    let ended = until_shutdown(shared.shutdown.subscribe(), rest).await;
    if ended.is_none() && reshape_unsent {
        // The owed marker is already cleared, and boot restores a
        // checkpointed index with its old parameters.
        let error = crate::Error::Internal {
            detail: "shutdown ended the SetParams wait: a core that refused it keeps its \
                     old graph shape until the index is rebuilt"
                .to_string(),
        };
        report(&error, "set_params_shutdown", &target);
    }
}

/// Resolve a handed-off parameter install once every core answered.
async fn finish_put(
    shared: &SharedState,
    entry: &StoredVectorIndexParams,
    stage: PutStage,
    minted: SentRecords,
) {
    let target = IndexTarget::of(entry);
    let (refused, rebuild) = match stage {
        PutStage::SetParams(set_params) => {
            let refused = set_params.into_final_refusals().await;
            if refused.is_empty() {
                minted.settle();
                return;
            }
            let rebuild = fan_out(shared, &fanout(&target), &rebuild_plan(entry)).await;
            (refused, rebuild)
        }
        PutStage::Rebuild { refused, rebuild } => (refused, rebuild),
    };
    let reshaped = rebuild.into_final_refusals().await;
    close_put(&target, refused, reshaped, minted);
}

/// Close a parameter install's window from both answer sets. A core that
/// refused `SetParams` and the reshape missed the change.
fn close_put(
    target: &IndexTarget<'_>,
    refused: Vec<usize>,
    reshaped: Vec<usize>,
    minted: SentRecords,
) {
    let missed: Vec<usize> = refused
        .into_iter()
        .filter(|core_id| reshaped.contains(core_id))
        .collect();
    if missed.is_empty() {
        minted.settle();
        return;
    }
    let error = crate::Error::Internal {
        detail: format!("cores did not apply the vector index change: {missed:?}"),
    };
    report(&error, "set_params_dispatch", target);
    // A core that missed the change still needs restart replay to reach the
    // record.
    minted.hold();
}

/// Remove one vector index from this node: append and fsync the drop record,
/// then dispatch `DropIndex` to every core.
///
/// Runs in a task the caller does not own, and returns once every core
/// answered or the dispatch deadline passed, as [`put_async`] does.
///
/// # Errors
///
/// As [`put_async`]. The drop record is durable before any such error.
pub async fn delete_async(
    database_id: u64,
    tenant_id: u64,
    collection: String,
    field_name: String,
    shared: Arc<SharedState>,
) -> crate::Result<()> {
    let stamp = crate::wal::manager::effect_stamp::effect_stamp();
    let (ready_tx, ready_rx) = oneshot::channel();
    tokio::spawn(crate::wal::manager::effect_stamp::with_effect_stamp(
        stamp,
        drop_index(
            IndexName {
                database_id,
                tenant_id,
                collection,
                field_name,
            },
            shared,
            ready_tx,
        ),
    ));
    ready_rx.await.unwrap_or_else(|_| Err(unreported("drop")))
}

/// An owned index name, for the task that drops the index.
struct IndexName {
    database_id: u64,
    tenant_id: u64,
    collection: String,
    field_name: String,
}

async fn drop_index(
    name: IndexName,
    shared: Arc<SharedState>,
    ready: oneshot::Sender<crate::Result<()>>,
) {
    let target = IndexTarget {
        database_id: name.database_id,
        tenant_id: name.tenant_id,
        collection: &name.collection,
        field_name: &name.field_name,
    };
    let plan = drop_index_plan(name.database_id, &name.collection, &name.field_name);

    // The vector writes this drop cancels are already fsynced in this node's
    // log, so replay rebuilds the dropped index unless the drop record is
    // durable too. Append and fsync before touching the cores. The record's
    // outcome-floor window closes once every core gave its final answer.
    let minted = MintedRecords::open(&shared.outcome_floor);
    match append_redo(&shared, &target, &plan, &minted) {
        Ok(Some(lsn)) => {
            if let Err(error) = shared.wal.wait_durable(lsn).await {
                report(&error, "drop_index_fsync", &target);
            }
        }
        Ok(None) => {
            let error = crate::Error::Internal {
                detail: "vector index drop minted no WAL record".to_string(),
            };
            report(&error, "drop_index_wal_append", &target);
        }
        Err(error) => report(&error, "drop_index_wal_append", &target),
    }

    // The cores hold the record from the enqueue. It closes from their
    // answers, and an aborted task holds it.
    let sent = send_to_every_core(&shared, &fanout(&target), &plan);
    let minted = SentRecords::sent(minted);
    let answered = fanout(&target);
    let first = sent.answers(&answered);
    let Some(answers) = until_shutdown(shared.shutdown.subscribe(), first).await else {
        let _ = ready.send(Err(shut_down("drop", &target)));
        return;
    };
    // Cores still working past the deadline answer later. The caller moves
    // on while this task waits for their final answers.
    let _ = ready.send(Ok(()));
    // Shutdown ends the wait, and the dropped window holds its record.
    let rest = async {
        let refused = answers.into_final_refusals().await;
        close_drop(&target, refused, minted);
    };
    until_shutdown(shared.shutdown.subscribe(), rest).await;
}

/// Close a drop's window from the cores that did not drop the index.
fn close_drop(target: &IndexTarget<'_>, refused: Vec<usize>, minted: SentRecords) {
    if refused.is_empty() {
        minted.settle();
        return;
    }
    let error = crate::Error::Internal {
        detail: format!("cores did not apply the vector index change: {refused:?}"),
    };
    report(&error, "drop_index_dispatch", target);
    // A core that kept the index still needs restart replay to reach the
    // drop record.
    minted.hold();
}

/// Append `plan`'s redo record to this node's WAL under `minted`'s window,
/// returning its LSN.
fn append_redo(
    shared: &SharedState,
    target: &IndexTarget<'_>,
    plan: &PhysicalPlan,
    minted: &MintedRecords,
) -> crate::Result<Option<Lsn>> {
    let database_id = DatabaseId::new(target.database_id);
    let owner = RecordOwner {
        tenant_id: TenantId::new(target.tenant_id),
        database_id,
        vshard_id: nodedb_types::CollectionKey::from_bare(database_id, target.collection).vshard(),
    };
    let outcome = minted.append_plan(
        &shared.wal,
        owner,
        plan,
        // A vector index change writes no row; its records carry no row
        // image, and the source names the committed DDL that ran it.
        crate::event::EventSource::User,
    )?;
    Ok(outcome.lsn)
}

/// Name this index for the core fan-out's ack line and error detail.
fn fanout<'a>(target: &'a IndexTarget<'a>) -> CoreFanout<'a> {
    CoreFanout {
        database_id: target.database_id,
        tenant_id: target.tenant_id,
        collection: target.collection,
        what: "vector index change",
        detail: target.field_name,
    }
}

/// File the one report for a stage this node lost, naming the index.
fn report(error: &crate::Error, stage: &'static str, target: &IndexTarget<'_>) {
    crate::diag::vector_index_not_applied(
        error,
        stage,
        target.database_id,
        target.tenant_id,
        target.collection,
        target.field_name,
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::wal::manager::effect_stamp::with_effect_stamp;

    /// The record the spawned install task appends carries the caller's stamp.
    #[tokio::test]
    async fn effect_stamp_crosses_spawned_vector_apply_task() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Arc::new(
            crate::wal::manager::WalManager::open_for_testing(&dir.path().join("wal"))
                .expect("open wal"),
        );
        let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
        let shared = SharedState::new(dispatcher, Arc::clone(&wal)).expect("shared state");
        let entry = StoredVectorIndexParams {
            database_id: DatabaseId::DEFAULT.as_u64(),
            tenant_id: 1,
            collection: "docs".into(),
            field_name: "embedding".into(),
            dim: 3,
            metric: "l2".into(),
            m: 16,
            ef_construction: 200,
            index_type: String::new(),
            pq_m: 0,
            ivf_cells: 0,
            ivf_nprobe: 0,
            modification_hlc: Default::default(),
        };

        // No core answers, so the call ends at its dispatch deadline or here.
        // The record is appended before the dispatch either way.
        let _ = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            with_effect_stamp(Some(42), put_async(entry, shared)),
        )
        .await;

        wal.sync().expect("sync");
        let stamps: Vec<u64> = wal
            .replay()
            .expect("replay")
            .into_iter()
            .map(|r| r.header.commit_hlc)
            .collect();
        assert!(!stamps.is_empty(), "the install appended no record");
        assert!(stamps.iter().all(|s| *s == 42), "{stamps:?}");
    }
}
