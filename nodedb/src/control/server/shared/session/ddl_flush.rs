// SPDX-License-Identifier: BUSL-1.1

//! COMMIT-time drain of a connection's buffered transactional DDL.
//!
//! One transaction's DDL commits as a single unit through the metadata raft
//! group, fenced by a preparation lease. Every node runs a metadata group, a
//! one-node cluster included. A state with none refuses the COMMIT with a
//! typed error.
//!
//! A crash after `finalize_pending` but before buffered DML dispatch
//! completes leaves the metadata log unable to tell whether the DML landed —
//! true of any buffered-DML transaction, DDL or not.

use std::sync::Arc;

use nodedb_cluster::{MetadataEntry, PendingDdlObject, encode_entry};

use crate::control::catalog_entry::{self, CatalogEntry};
use crate::control::data_log_targets::DataLogTargets;
use crate::control::lease::DrainHolds;
use crate::control::metadata_proposer::{DdlPrepareLease, MetadataRaftHandle};
use crate::control::state::SharedState;

use super::connection::SessionId;
use super::ddl_buffer::{DdlBuffer, take};
use super::ddl_reversal::committed_before_image;
#[cfg(test)]
use super::ddl_reversal::reverse_create;
use super::store::SessionStore;

/// What COMMIT must do with this connection's buffered DDL before any
/// buffered DML dispatches. Built once by [`begin_commit`], which drains the
/// buffer — nothing after it can call [`take`] again for this COMMIT.
pub(super) enum DdlCommitPlan<'a> {
    /// Nothing needs the pending path: nothing was buffered, or only consumer
    /// offset commits, which already applied without the preparation lease.
    None,
    /// Buffered DDL already reserved via `DdlPendingPropose`. The caller
    /// must call [`finalize_pending`] on this handle before dispatching any
    /// buffered DML, then, on any dispatch failure, propose compensation
    /// for `handle.objects()` via `ddl_compensate::compensate_finalized`.
    Pending(PendingDdlHandle<'a>),
}

/// Drain the connection's DDL buffer and reserve it through the metadata
/// group.
///
/// Takes the buffer exactly once for the whole COMMIT — the returned plan
/// carries it, never a second [`take`]. `sessions`/`session_id` identify the
/// calling transaction so a same-transaction ALTER can exclude its own
/// buffered-write lease hold from the descriptor drain instead of waiting on
/// a hold it owns itself.
pub(super) async fn begin_commit<'a>(
    state: &'a SharedState,
    sessions: &SessionStore,
    session_id: SessionId,
) -> crate::Result<DdlCommitPlan<'a>> {
    let Some(buffered) = take() else {
        return Ok(DdlCommitPlan::None);
    };
    if buffered.is_empty() {
        return Ok(DdlCommitPlan::None);
    }
    let buffered = match commit_offsets_only(state, buffered).await? {
        Some(rest) => rest,
        None => return Ok(DdlCommitPlan::None),
    };
    let handle = state.metadata_raft_handle()?;
    propose_pending_buffered(state, sessions, session_id, handle, buffered)
        .await
        .map(DdlCommitPlan::Pending)
}

/// Commit a buffer that holds only consumer offset commits, without the DDL
/// preparation lease, and return `None`. Return any other buffer untouched.
///
/// An offset commit applies as a monotonic max and stamps no descriptor
/// version, so it needs no lease. It applies at the point a finalize does,
/// before the buffered DML dispatches, and a failed DML never lowers it, as
/// with a finalized batch. A buffer that mixes offsets with other DDL stays
/// one pending batch under the lease, so the offsets commit with that DDL or
/// not at all.
async fn commit_offsets_only(
    state: &SharedState,
    buffered: DdlBuffer,
) -> crate::Result<Option<DdlBuffer>> {
    let commits: Option<Vec<_>> = buffered
        .iter()
        .map(|item| match &item.entry {
            CatalogEntry::CommitConsumerOffsets(commit) => {
                Some((commit.as_ref().clone(), item.audit.clone()))
            }
            _ => None,
        })
        .collect();
    let Some(commits) = commits else {
        return Ok(Some(buffered));
    };
    for (commit, audit) in commits {
        crate::control::metadata_proposer::propose_cursor_commit_audited(state, commit, audit)
            .await?;
    }
    Ok(None)
}

/// Fencing token, metadata log index, preparation lease, and reserved
/// objects of one propose/finalize window. `handle` is always passed by
/// value into [`finalize_pending`], which releases the lease on success and
/// on failure. `objects` is cloned out before that move so a dispatch
/// failure that follows can still build compensation via
/// `ddl_compensate::compensate_finalized`.
pub(super) struct PendingDdlHandle<'a> {
    token: u64,
    log_index: u64,
    /// The preparation lease this window holds. [`finalize_pending`]
    /// releases it. A handle dropped unfinalized releases it from `Drop`.
    lease: DdlPrepareLease<'a>,
    objects: Vec<PendingDdlObject>,
    /// The data-log steps the reserved DDL owes its collections.
    /// [`finalize_pending`] runs them once it applied.
    data_log_targets: DataLogTargets,
}

impl PendingDdlHandle<'_> {
    /// The reserved objects, for building compensation after
    /// `finalize_pending` has consumed this handle.
    pub(super) fn objects(&self) -> &[PendingDdlObject] {
        &self.objects
    }
}

/// Propose `entry` to the metadata group and wait until this node's applied
/// watermark reaches its log index, until the statement deadline.
pub(super) async fn propose_and_await(
    state: &SharedState,
    handle: &dyn MetadataRaftHandle,
    entry: &MetadataEntry,
) -> crate::Result<u64> {
    let raw = encode_entry(entry).map_err(|e| crate::Error::Internal {
        detail: format!("metadata entry encode: {e}"),
    })?;
    let log_index = handle.propose_async(raw).await?;
    crate::control::metadata_proposer::wait::await_metadata_apply(state, log_index).await
}

/// Reserve `buffered` under a fresh fencing token via `DdlPendingPropose`,
/// without dispatching any DML. Takes the preparation lock and lease, drains
/// and stamps the batch, then reserves each stamped statement as a
/// [`PendingDdlObject`] instead of applying it.
///
/// A failure ends every drain it started, cancels any pending record its
/// propose left, and releases the lease before it returns. On success the
/// record owns the drains: its finalize's catalog entries end them, and so
/// does its cancel.
async fn propose_pending_buffered<'a>(
    state: &'a SharedState,
    sessions: &SessionStore,
    session_id: SessionId,
    handle: &'a Arc<dyn MetadataRaftHandle>,
    buffered: DdlBuffer,
) -> crate::Result<PendingDdlHandle<'a>> {
    let _local_guard = crate::control::metadata_proposer::lock_ddl_preparation_async(state).await;
    let lease =
        crate::control::metadata_proposer::acquire_ddl_prepare_lease_async(state, handle.as_ref())
            .await?;
    let mut drains = DrainHolds::new(state);
    let reserved = reserve_buffered(
        state,
        sessions,
        session_id,
        handle.as_ref(),
        lease.token(),
        &mut drains,
        buffered,
    )
    .await;
    match reserved {
        Ok(Reserved {
            log_index,
            objects,
            data_log_targets,
        }) => {
            drains.keep();
            Ok(PendingDdlHandle {
                token: lease.token(),
                log_index,
                lease,
                objects,
                data_log_targets,
            })
        }
        Err(error) => {
            drains.end().await;
            lease.abandon().await;
            Err(error)
        }
    }
}

/// What [`reserve_buffered`] reserved.
struct Reserved {
    log_index: u64,
    objects: Vec<PendingDdlObject>,
    /// The data-log steps the reserved DDL owes its collections.
    data_log_targets: DataLogTargets,
}

/// Drain, stamp, and reserve `buffered` under the preparation lease `token`.
/// Returns the reservation's log index, its reserved objects, and the
/// data-log steps it owes its collections. Every drain it starts is
/// recorded in `drains`, for the caller to keep or end.
async fn reserve_buffered(
    state: &SharedState,
    sessions: &SessionStore,
    session_id: SessionId,
    handle: &dyn MetadataRaftHandle,
    token: u64,
    drains: &mut DrainHolds<'_>,
    buffered: DdlBuffer,
) -> crate::Result<Reserved> {
    // Checked under the preparation lease, which every DDL takes: no other
    // role or user change commits between this check and the finalize, so
    // the finalize never applies part of the batch.
    super::create_guard::check_batch(&buffered, state)?;
    crate::control::catalog_entry::role_rules::check_batch(
        buffered.iter().map(|item| &item.entry),
        state.credentials.catalog(),
    )?;
    crate::control::catalog_entry::database_names::check_batch(
        buffered.iter().map(|item| &item.entry),
        state.credentials.catalog(),
    )?;
    let census = state
        .emergency
        .two_person_enrolled()
        .then(|| crate::control::security::emergency_latch::census(state));
    crate::control::catalog_entry::role_rules::check_two_person_batch(
        buffered.iter().map(|item| &item.entry),
        state.credentials.catalog(),
        census.as_ref(),
    )?;
    // The same lease holds back every other full-text record of the batch's
    // collections, so the records never land in disagreement.
    crate::control::server::shared::ddl::neutral::collection::text_analysis::check_entries(
        buffered.iter().map(|item| &item.entry),
        state.credentials.catalog(),
    )?;
    // A plain CREATE COLLECTION buffered in this transaction must still find
    // its name absent under the preparation lease, or COMMIT aborts with 42P07
    // instead of overwriting another session's collection.
    check_collection_creates(&buffered, state.credentials.catalog())?;

    for item in &buffered {
        if let Some((descriptor_id, prior_version)) =
            crate::control::lease::descriptor_id_and_prior_version(&item.entry, state)?
            && prior_version > 0
        {
            // Exclude the calling transaction's own statement-time lease
            // hold on this descriptor (a buffered write to the collection
            // this same transaction is altering) — a session cannot
            // conflict with itself.
            let own_holds =
                sessions.own_lease_hold_count(session_id, &descriptor_id, prior_version);
            drains.hold(descriptor_id.clone(), nodedb_cluster::DrainOwner::Ddl);
            crate::control::lease::drain_for_ddl_async(
                state,
                descriptor_id,
                prior_version,
                crate::control::metadata_proposer::DEFAULT_DRAIN_TIMEOUT,
                own_holds,
            )
            .await?;
        }
    }

    let audits: Vec<_> = buffered.iter().map(|item| item.audit.clone()).collect();
    let entries: Vec<_> = buffered.into_iter().map(|item| item.entry).collect();
    let catalog = state.credentials.catalog();
    let stamped = catalog_entry::descriptor_stamp::stamp_batch(entries, &state.hlc_clock, catalog)?;
    // Read against the committed rows, which the reservation leaves unchanged
    // until the finalize applies.
    let data_log_targets = DataLogTargets::of(catalog, &stamped)?;

    let mut objects = Vec::with_capacity(stamped.len());
    for (entry, audit) in stamped.iter().zip(&audits) {
        let payload = catalog_entry::encode(entry)?;
        let wire = match audit.clone() {
            Some(ctx) => MetadataEntry::CatalogDdlAudited {
                payload,
                auth_user_id: ctx.auth_user_id,
                auth_user_name: ctx.auth_user_name,
                sql_text: ctx.sql_text,
            },
            None => MetadataEntry::CatalogDdl { payload },
        };
        objects.push(match committed_before_image(entry, catalog)? {
            Some(before_image) => PendingDdlObject::Alter {
                entry: Box::new(wire),
                before_image,
            },
            None => PendingDdlObject::Create {
                entry: Box::new(wire),
            },
        });
    }

    let pending = MetadataEntry::DdlPendingPropose {
        token,
        objects: objects.clone(),
        proposed_at: state.hlc_clock.now(),
    };
    crate::control::metadata_proposer::batch_size::refuse_oversized_batch(&pending)?;

    // Durable before the batch reserves anything, so a failed record refuses the COMMIT.
    crate::control::metadata_proposer::audit_intent::record_ddl_intents(
        state,
        &stamped
            .iter()
            .zip(&audits)
            .map(|(entry, audit)| (entry, audit.as_ref()))
            .collect::<Vec<_>>(),
    )?;
    let log_index = propose_and_await(state, handle, &pending).await?;
    // The propose reserves only while `token` owns the lease. A lease the
    // metadata leader reclaimed meanwhile left no record.
    if !state.pending_ddl.contains(token) {
        return Err(crate::Error::MetadataDdlSuperseded { log_index });
    }
    Ok(Reserved {
        log_index,
        objects,
        data_log_targets,
    })
}

/// Commit the objects `handle` reserved: propose `DdlPendingFinalize`, wait
/// for local apply, then release the preparation lease `handle` has held
/// since [`begin_commit`] constructed it via `propose_pending_buffered`.
/// The authorization barrier runs after the release, as on the
/// single-statement path.
///
/// The only other place a `DdlPendingPropose` record can be resolved is the
/// metadata leader's lease reclaim (`metadata_proposer::ddl_reclaim`), which
/// proposes `DdlPendingCancel` for a reclaimed owner's stranded record. A
/// finalize after that reclaim applies nothing and fails here, so the client
/// never sees a commit the cluster dropped.
pub(super) async fn finalize_pending(
    state: &SharedState,
    handle: PendingDdlHandle<'_>,
) -> crate::Result<()> {
    let PendingDdlHandle {
        token,
        log_index,
        lease,
        objects,
        data_log_targets,
    } = handle;
    tracing::debug!(token, log_index, "finalizing pending DDL");
    let finalized = finalize_reserved(state, token, &objects).await;
    // A finalize whose outcome is unknown can still apply, or never apply and
    // leave its record. The abandon's cancel follows it in the log, so it is a
    // no-op after an applied finalize and resolves the record otherwise.
    match &finalized {
        Ok(_) => lease.release().await,
        Err(_) => lease.abandon().await,
    }
    let (log_index, bears_authorization) = finalized?;
    // A changed constraint set is live on the collection's data log before
    // COMMIT returns, so the first CRDT apply after it is not fenced. The
    // document index steps run before any buffered DML dispatches. The
    // finalize is committed, so a failed constraint install or index step
    // never fails COMMIT.
    data_log_targets.install(state).await;
    if bears_authorization {
        super::ddl_authorization::barrier_at(state, log_index).await?;
    }
    Ok(())
}

/// Propose `DdlPendingFinalize` for `token` and wait until it applied here.
/// Returns its log index, and whether `objects` change authorization state.
async fn finalize_reserved(
    state: &SharedState,
    token: u64,
    objects: &[PendingDdlObject],
) -> crate::Result<(u64, bool)> {
    let raft_handle = state.metadata_raft_handle()?;
    let bears_authorization = super::ddl_authorization::objects_bear_authorization(objects)?;
    let log_index = propose_and_await(
        state,
        raft_handle.as_ref(),
        &MetadataEntry::DdlPendingFinalize { token },
    )
    .await?;
    // The finalize applies only while `token` owns the lease. A reclaim
    // cancels the record first, so a finalize that found nothing applied
    // nothing.
    if state
        .metadata_ddl
        .applied_token
        .load(std::sync::atomic::Ordering::Acquire)
        != token
    {
        return Err(crate::Error::MetadataDdlSuperseded { log_index });
    }
    Ok((log_index, bears_authorization))
}

/// Reject a plain `CREATE COLLECTION` / `CREATE TABLE` buffered in this
/// transaction when the collection already exists in the committed catalog (or
/// was already created earlier in this batch) with no preceding drop in the
/// same batch. Runs under the DDL preparation lease so no concurrent DDL can
/// race between this check and `DdlPendingFinalize`.
fn check_collection_creates(
    buffered: &[super::ddl_buffer::BufferedDdl],
    catalog: &crate::control::security::catalog::SystemCatalog,
) -> crate::Result<()> {
    let mut dropped: std::collections::HashSet<(u64, u64, String)> =
        std::collections::HashSet::new();
    let mut created: std::collections::HashSet<(u64, u64, String)> =
        std::collections::HashSet::new();
    for item in buffered {
        match &item.entry {
            CatalogEntry::DeactivateCollection {
                database_id,
                tenant_id,
                name,
                ..
            }
            | CatalogEntry::PurgeCollection {
                database_id,
                tenant_id,
                name,
                ..
            } => {
                let key = (*database_id, *tenant_id, name.clone());
                created.remove(&key);
                dropped.insert(key);
            }
            CatalogEntry::PutCollection(stored) if item.create_must_be_absent => {
                let key = (
                    stored.database_id.as_u64(),
                    stored.tenant_id,
                    stored.name.clone(),
                );
                if !dropped.contains(&key) {
                    if created.contains(&key) {
                        return Err(crate::Error::from(
                            crate::control::server::shared::ddl::DdlError::new(
                                "42P07",
                                format!("collection '{}' already exists", stored.name),
                            ),
                        ));
                    }
                    if let Some(existing) = catalog.get_committed_collection(
                        stored.database_id,
                        stored.tenant_id,
                        &stored.name,
                    )? {
                        let message = if existing.is_active {
                            format!("collection '{}' already exists", stored.name)
                        } else {
                            format!(
                                "collection '{}' already exists (dropped; retry CREATE COLLECTION)",
                                stored.name
                            )
                        };
                        return Err(crate::Error::from(
                            crate::control::server::shared::ddl::DdlError::new("42P07", message),
                        ));
                    }
                }
                dropped.remove(&key);
                created.insert(key);
            }
            _ => {}
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "ddl_flush_tests.rs"]
mod tests;
