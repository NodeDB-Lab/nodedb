// SPDX-License-Identifier: BUSL-1.1

//! Cluster-wide write stop on a KV clone's source for the copy.
//!
//! KV keeps no row versions. An overwrite keeps the key's surrogate, and a
//! delete removes the row, so neither a surrogate ceiling nor an as-of bound
//! can hide a source write made after the clone. The copy is exact only if no
//! source write lands while it runs.
//!
//! The replicated descriptor drain gives that on every node: its start entry
//! applies everywhere, every node's planner then refuses a new plan on the
//! source collection, and the start returns only once no node holds a lease
//! on it, so no write admitted earlier is still in flight. The materializer's
//! own source scans run as pre-built gateway plans, which take no lease, so
//! the drain does not block them.
//!
//! The drain is owned by the clone collection
//! ([`nodedb_cluster::DrainOwner::CloneMaterialize`]) and covers every
//! descriptor version. A DDL on the source neither ends it nor escapes it by
//! bumping the version, and two copies from one source each hold their own.
//!
//! ## Claims and recovery
//!
//! A replicated claim row (`_system.clone_source_drains`) is written before
//! the drain starts and removed after it ends. A crash leaves the claim, and
//! [`recover_orphaned_source_drains`], run by the singleton worker before each
//! sweep, then settles it: a claim whose clone collection still needs its
//! copy stays, and the sweep re-drives that copy under the drain. Any other
//! claim ends its drain and is removed. The drain always ends before its claim
//! goes, so no crash leaves a drain with no claim to find it.

use std::future::Future;

use crate::control::catalog_entry::CatalogEntry;
use crate::control::clone::cow_entry::replicate_async;
use crate::control::lease::{drain_for_owner_async, end_drain_async, move_source_descriptor};
use crate::control::metadata_proposer::DEFAULT_DRAIN_TIMEOUT;
use crate::control::security::catalog::StoredCollection;
use crate::control::security::catalog::clone_source_drains::CloneSourceDrain;
use crate::control::state::SharedState;

/// Await `copy` with the source collection of `coll` drained cluster-wide.
///
/// A collection whose source no longer exists has no writer to stop.
pub(super) async fn with_source_drain<T>(
    state: &SharedState,
    coll: &StoredCollection,
    copy: impl Future<Output = crate::Result<T>>,
) -> crate::Result<T> {
    let Some(origin) = &coll.cloned_from else {
        return copy.await;
    };
    if state
        .credentials
        .catalog()
        .get_collection(
            origin.source_database,
            coll.tenant_id,
            &origin.source_collection,
        )?
        .is_none()
    {
        return copy.await;
    }
    let claim = CloneSourceDrain {
        clone_database: coll.database_id.as_u64(),
        tenant_id: coll.tenant_id,
        clone_collection: coll.name.clone(),
        source_database: origin.source_database.as_u64(),
        source_collection: origin.source_collection.clone(),
    };
    replicate_async(
        state,
        &CatalogEntry::PutCloneSourceDrain(Box::new(claim.clone())),
    )
    .await?;
    if let Err(error) = drain_for_owner_async(
        state,
        source_descriptor(&claim),
        drain_owner(&claim),
        DEFAULT_DRAIN_TIMEOUT,
    )
    .await
    {
        // `drain_for_owner_async` ended its own drain on failure.
        release(state, &claim).await?;
        return Err(error);
    }
    let copied = copy.await;
    let released = release(state, &claim).await;
    let value = copied?;
    released?;
    Ok(value)
}

/// Settle every claim no running copy needs. Run by the singleton worker.
///
/// A claim whose clone collection still delegates to its source stays: the
/// sweep re-drives that copy, which ends the drain when it finishes. Every
/// other claim ends its own drain and is removed.
pub(super) async fn recover_orphaned_source_drains(state: &SharedState) -> crate::Result<()> {
    let claims = state.credentials.catalog().list_clone_source_drains()?;
    for claim in claims {
        let still_cloning = state
            .credentials
            .catalog()
            .get_collection(
                claim.clone_database_id(),
                claim.tenant_id,
                &claim.clone_collection,
            )?
            .is_some_and(|coll| coll.cloned_from.is_some());
        if !still_cloning {
            release(state, &claim).await?;
        }
    }
    Ok(())
}

/// End `claim`'s own drain, then remove the claim. Other owners' drains on
/// the source stay. The drain ends first: a crash in between leaves a claim
/// that recovery settles again.
async fn release(state: &SharedState, claim: &CloneSourceDrain) -> crate::Result<()> {
    end_drain_async(state, source_descriptor(claim), drain_owner(claim)).await?;
    replicate_async(
        state,
        &CatalogEntry::DeleteCloneSourceDrain {
            clone_database: claim.clone_database,
            tenant_id: claim.tenant_id,
            clone_collection: claim.clone_collection.clone(),
        },
    )
    .await
}

fn drain_owner(claim: &CloneSourceDrain) -> nodedb_cluster::DrainOwner {
    nodedb_cluster::DrainOwner::CloneMaterialize {
        clone_database: claim.clone_database,
        tenant_id: claim.tenant_id,
        clone_collection: claim.clone_collection.clone(),
    }
}

fn source_descriptor(claim: &CloneSourceDrain) -> nodedb_cluster::DescriptorId {
    move_source_descriptor(
        claim.source_database,
        claim.tenant_id,
        &claim.source_collection,
    )
}

#[cfg(test)]
#[path = "source_drain_tests.rs"]
mod tests;
