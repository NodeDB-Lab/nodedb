// SPDX-License-Identifier: BUSL-1.1

//! Propose several catalog entries as one metadata commit.

use nodedb_cluster::{METADATA_GROUP_ID, MetadataEntry};

use crate::control::catalog_entry::collection_limits::check_collection_limits;
use crate::control::catalog_entry::{self, CatalogEntry};
use crate::control::data_log_targets::DataLogTargets;
use crate::control::lease::DrainHolds;
use crate::control::security::catalog::SystemCatalog;
use crate::control::server::shared::session::ddl_buffer;
use crate::control::server::shared::write_admission::check_mirror_ddl;
use crate::control::state::SharedState;
use crate::error::Error;

use super::catalog::{catalog_ddl_entry, propose_prepared};
use super::ddl_prepare::{acquire_ddl_prepare_lease_async, lock_ddl_preparation_async};
use super::handle::MetadataRaftHandle;
use super::timeouts::DEFAULT_DRAIN_TIMEOUT;

/// What happened to the entries a batch plan built.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchOutcome {
    /// Replicated through the metadata group and applied here at this index.
    Replicated { log_index: u64 },
    /// Every entry joined the open DDL transaction.
    Buffered,
    /// The plan built no entries: nothing was proposed, buffered, or applied.
    Empty,
}

/// The entries a batch plan built, and what happened to them.
pub struct CatalogBatch {
    pub outcome: BatchOutcome,
    /// Stamped as applied on the `Replicated` path.
    pub entries: Vec<CatalogEntry>,
}

impl CatalogBatch {
    fn empty() -> Self {
        Self {
            outcome: BatchOutcome::Empty,
            entries: Vec::new(),
        }
    }
}

/// Build entries with `plan` and propose them as one metadata commit, on any
/// runtime flavor.
///
/// `plan` runs under the DDL preparation lock and lease, so no other DDL
/// changes the catalog between the plan and the commit. The batch applies at
/// one log index on every node, entry by entry in plan order, and a restart
/// replays it as one unit.
///
/// Every wait is awaited: the preparation lock and lease, the descriptor
/// drains, the commit's apply, and the authorization barrier.
pub async fn propose_catalog_batch_async(
    shared: &SharedState,
    plan: impl FnOnce(&SystemCatalog) -> crate::Result<Vec<CatalogEntry>>,
) -> Result<CatalogBatch, Error> {
    propose_catalog_batch_checked_async(shared, plan, std::future::ready(Ok(()))).await
}

/// Propose `entry` when `check` passes on the catalog it is proposed over.
///
/// `check` runs under the DDL preparation lock and lease, so no other
/// definition commits between it and the entry. A statement that did slow work
/// after it read the catalog repeats its check here. The inner error is the
/// refusal of `check`: nothing was proposed.
pub async fn propose_checked_entry_async<E>(
    shared: &SharedState,
    entry: CatalogEntry,
    check: impl FnOnce(&SystemCatalog) -> Result<(), E>,
) -> crate::Result<Result<(), E>> {
    let mut refused = None;
    propose_catalog_batch_async(shared, |catalog| {
        if let Err(error) = check(catalog) {
            refused = Some(error);
            return Ok(Vec::new());
        }
        Ok(vec![entry])
    })
    .await?;
    Ok(refused.map_or(Ok(()), Err))
}

/// [`propose_catalog_batch_async`] with a `check` of the collections' rows.
///
/// `check` runs after every descriptor the batch changes has drained and
/// before the batch commits. No statement writes those collections between
/// the check and the apply, and an open transaction that wrote one of them
/// ended first. An error from `check` refuses the batch.
///
/// A buffered batch drains at COMMIT, so `check` has no such guarantee there.
/// A caller that needs it refuses to run in a transaction block.
pub async fn propose_catalog_batch_checked_async(
    shared: &SharedState,
    plan: impl FnOnce(&SystemCatalog) -> crate::Result<Vec<CatalogEntry>>,
    check: impl Future<Output = crate::Result<()>>,
) -> Result<CatalogBatch, Error> {
    let catalog = shared.credentials.catalog();
    propose_planned(shared, move || std::future::ready(plan(catalog)), check).await
}

/// [`propose_catalog_batch_async`] for a plan that awaits, such as one that
/// allocates an id, while it holds the DDL preparation lock and lease.
pub async fn propose_catalog_batch_async_plan<F, Fut>(
    shared: &SharedState,
    plan: F,
) -> Result<CatalogBatch, Error>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = crate::Result<Vec<CatalogEntry>>>,
{
    propose_planned(shared, plan, std::future::ready(Ok(()))).await
}

async fn propose_planned<F, Fut>(
    shared: &SharedState,
    plan: F,
    check: impl Future<Output = crate::Result<()>>,
) -> Result<CatalogBatch, Error>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = crate::Result<Vec<CatalogEntry>>>,
{
    if ddl_buffer::is_active() {
        check.await?;
        let entries = plan().await?;
        if entries.is_empty() {
            return Ok(CatalogBatch::empty());
        }
        check_mirror_ddl(shared, &entries)?;
        entries.iter().try_for_each(check_collection_limits)?;
        for entry in &entries {
            ddl_buffer::try_buffer(entry.clone());
        }
        ddl_buffer::observe_targets(shared.credentials.catalog())?;
        return Ok(CatalogBatch {
            outcome: BatchOutcome::Buffered,
            entries,
        });
    }
    let handle = shared.metadata_raft_handle()?;

    // The guards drop before the authorization barrier below, as on the
    // single-entry path.
    let Some((log_index, entries, data_log_targets)) =
        propose_replicated(shared, handle.as_ref(), plan, check).await?
    else {
        return Ok(CatalogBatch::empty());
    };
    // A changed constraint set is live on the collection's data log before
    // the batch returns, so the first CRDT apply after it is not fenced. The
    // batch is committed, so a failed constraint install or document index
    // step never fails it.
    data_log_targets.install(shared).await;
    if entries.iter().any(CatalogEntry::bears_authorization) {
        crate::control::security::auth_lease::authorization_barrier(
            shared,
            vec![nodedb_cluster::GroupCoverage {
                group_id: METADATA_GROUP_ID,
                through: log_index,
            }],
            crate::control::server::shared::session::StatementDeadline::barrier_of_statement(
                shared,
            ),
        )
        .await?;
    }
    Ok(CatalogBatch {
        outcome: BatchOutcome::Replicated { log_index },
        entries,
    })
}

/// A replicated batch: its log index, its stamped entries, and the data-log
/// steps it owes its collections.
type ReplicatedBatch = (u64, Vec<CatalogEntry>, DataLogTargets);

/// Plan, drain, stamp, and propose a batch under the preparation lock and
/// lease, and wait until this node applied it. Returns the
/// [`ReplicatedBatch`], or `None` for a plan with no entries. Both guards
/// are released before it returns.
async fn propose_replicated<F, Fut>(
    shared: &SharedState,
    handle: &dyn MetadataRaftHandle,
    plan: F,
    check: impl Future<Output = crate::Result<()>>,
) -> Result<Option<ReplicatedBatch>, Error>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = crate::Result<Vec<CatalogEntry>>>,
{
    let _local_ddl_guard = lock_ddl_preparation_async(shared).await;
    let lease = acquire_ddl_prepare_lease_async(shared, handle).await?;
    let mut drains = DrainHolds::new(shared);
    let proposed: Result<Option<ReplicatedBatch>, Error> = async {
        let Some((entries, targets)) = plan_drain_and_stamp(shared, plan, &mut drains).await?
        else {
            return Ok::<_, Error>(None);
        };
        check.await?;
        // Under the lease no other full-text record commits, so records
        // that agree here still agree when the batch applies.
        crate::control::server::shared::ddl::neutral::collection::text_analysis::check_entries(
            &entries,
            shared.credentials.catalog(),
        )?;
        let mut wrapped = Vec::with_capacity(entries.len());
        for entry in &entries {
            wrapped.push(catalog_ddl_entry(entry)?);
        }
        let batch = MetadataEntry::Batch { entries: wrapped };
        // Refused before any intent is recorded or anything is proposed.
        super::batch_size::refuse_oversized_batch(&batch)?;
        let audit = crate::control::server::shared::session::audit_context::current();
        super::audit_intent::record_ddl_intents(
            shared,
            &entries
                .iter()
                .map(|entry| (entry, audit.as_ref()))
                .collect::<Vec<_>>(),
        )?;
        // A batch of slow purges applies for as long as the statement lets it.
        let log_index = propose_prepared(
            shared,
            handle,
            lease.token(),
            batch,
            crate::control::server::shared::session::StatementDeadline::of_statement(shared)
                .instant(),
        )
        .await?;
        Ok::<_, Error>(Some((log_index, entries, targets)))
    }
    .await;
    // The applied batch ended its drains. Any failure ends them here: a drain
    // has no wall-clock expiry. The ends are proposed after the batch, so they
    // are no-ops when a batch whose outcome was unknown applied after all.
    match &proposed {
        Ok(_) => drains.keep(),
        Err(_) => drains.end().await,
    }
    lease.release().await;
    proposed
}

/// Plan, drain, and stamp a batch, and name the data-log steps the stamped
/// batch owes. The caller holds the DDL preparation lock and lease, and owns
/// every drain recorded in `drains`. `None` is a plan with no entries.
async fn plan_drain_and_stamp<F, Fut>(
    shared: &SharedState,
    plan: F,
    drains: &mut DrainHolds<'_>,
) -> Result<Option<(Vec<CatalogEntry>, DataLogTargets)>, Error>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = crate::Result<Vec<CatalogEntry>>>,
{
    let catalog = shared.credentials.catalog();
    let entries = plan().await?;
    if entries.is_empty() {
        return Ok(None);
    }
    check_mirror_ddl(shared, &entries)?;
    entries.iter().try_for_each(check_collection_limits)?;
    drain_batch(shared, &entries, drains).await?;
    let stamped =
        catalog_entry::descriptor_stamp::stamp_batch(entries, &shared.hlc_clock, catalog)?;
    let targets = DataLogTargets::of(catalog, &stamped)?;
    Ok(Some((stamped, targets)))
}

/// Drain the prior version of every descriptor the batch changes, and record
/// each drain in `drains`.
async fn drain_batch(
    shared: &SharedState,
    entries: &[CatalogEntry],
    drains: &mut DrainHolds<'_>,
) -> Result<(), Error> {
    for entry in entries {
        if let Some((descriptor_id, prior_version)) =
            crate::control::lease::descriptor_id_and_prior_version(entry, shared)?
            && prior_version > 0
        {
            drains.hold(descriptor_id.clone(), nodedb_cluster::DrainOwner::Ddl);
            crate::control::lease::drain_for_ddl_async(
                shared,
                descriptor_id,
                prior_version,
                DEFAULT_DRAIN_TIMEOUT,
                0,
            )
            .await?;
        }
    }
    Ok(())
}
