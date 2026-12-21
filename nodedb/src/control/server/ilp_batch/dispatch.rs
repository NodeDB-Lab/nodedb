// SPDX-License-Identifier: BUSL-1.1

//! Authorize, quota-check, and Calvin-dispatch a preflighted ILP batch, with
//! a best-effort background catalog schema projection merge.

use std::sync::{Arc, LazyLock};

use tokio::sync::Semaphore;
use tracing::{debug, warn};

use crate::bridge::envelope::PhysicalPlan;
use crate::control::lease::QueryLeaseScope;
use crate::control::metadata_proposer::DEFAULT_DRAIN_TIMEOUT;
use crate::control::planner::calvin::{
    TxnDispatchPosition, TxnProvenance, TxnReads, dispatch_strict_atomic_tasks_to_calvin,
};
use crate::control::security::audit::ArcAuditEmitter;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::request_scope::ClientRequestScope;
use crate::control::server::ilp_auth::AuthenticatedIlpContext;
use crate::control::server::shared::authorization::authorize_task_set;
use crate::control::server::shared::clone_write::write_lease;
use crate::control::server::shared::metering::{PlanMeteringInfo, meter_dispatch};
use crate::control::server::shared::retry::{DrainWait, retry_on_schema_change};
use crate::control::server::shared::session::StatementDeadline;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};
use nodedb_physical::physical_plan::TimeseriesOp;
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};
use nodedb_types::Surrogate;

use super::preflight::{IlpMeasurementBatch, preflight_ilp_batch};

/// Dispatch an authorized, strictly parsed ILP batch to the Data Plane.
pub(crate) async fn flush_ilp_batch(
    state: &Arc<SharedState>,
    context: &AuthenticatedIlpContext,
    batch: &str,
) -> crate::Result<u64> {
    flush_authenticated_ilp_batch(
        state,
        context.identity(),
        context.database_id(),
        context.peer_addr(),
        batch,
    )
    .await
}

/// Strictly parse, authorize, and atomically ingest canonical ILP produced by
/// another authenticated external transport such as OTLP. Returns the number
/// of rows stored: the lines received less the lines the resolve rejected.
pub(crate) async fn flush_authenticated_ilp_batch(
    state: &Arc<SharedState>,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    peer_addr: &str,
    batch: &str,
) -> crate::Result<u64> {
    // Blacklist + account status, no rate limit: ILP/OTLP ingest is not the
    // per-query traffic the rate-limiter's cost table models, so charging it
    // against a query rate limit will throttle a legitimate high-volume
    // ingest client. A blacklisted or suspended/banned account must not be
    // able to keep ingesting, though — `check_blacklist_and_status` runs
    // that half of `check_request_admission`'s gate (plus the
    // internal-service exemption every other transport gets) using the real
    // peer address of the ILP connection or OTLP HTTP/gRPC request. The scope
    // is resolved against that same address, so `$auth.risk_score` is stamped
    // and an IP-conditional grant is evaluated for this sender rather than
    // being withheld.
    let request =
        ClientRequestScope::for_database(identity, state.auth_stores(), database_id, peer_addr)?;
    crate::control::server::session_auth::check_write_admission(state, &request)?;

    // Before the preflight, whose refusal carries no class. A mirror refuses
    // the batch whatever its lines hold, and creates no measurement.
    crate::control::server::shared::write_admission::check_mirror_writable(
        state,
        database_id,
        crate::event::EventSource::User,
        || Ok(true),
    )?;
    crate::control::server::shared::write_admission::check_wal_writable(state)?;

    let audit = ArcAuditEmitter(Arc::clone(&state.audit));
    let groups = preflight_ilp_batch(
        identity,
        database_id,
        batch,
        &state.permissions,
        &state.roles,
        &audit,
    )
    .map_err(|_| crate::Error::BadRequest {
        detail: "ILP batch rejected".into(),
    })?;

    // Quota accounting must only begin after the full batch is known valid and
    // all collection permissions have passed. The tenant is never caller input.
    let tenant_id = identity.tenant_id;
    state.check_tenant_quota(tenant_id)?;
    let _request = state.tenant_request_guard(tenant_id);

    flush_ilp_batch_inner(state, identity, database_id, peer_addr, groups).await
}

/// At most one schema-projection merge is ever in flight, process-wide.
///
/// The merge is a replicated catalog DDL, and every catalog DDL already
/// serializes on `MetadataDdlState::lock`. A second concurrent merge
/// can therefore only park a second task on a lock that admits one holder,
/// so one permit is both the useful and the safe bound — ingest can never
/// queue merges no matter how many ILP connections or OTLP requests are live.
static SCHEMA_PROJECTION_SLOT: LazyLock<Semaphore> = LazyLock::new(|| Semaphore::new(1));

/// Merge the ingest-inferred schema projection for `groups` off the caller's
/// task.
///
/// `merge_collection_fields_replicated` is a replicated DDL: it takes the
/// metadata DDL preparation lock, acquires the distributed preparation lease,
/// drains prior-version descriptor leases and waits for the local apply and
/// its Data Plane register — a chain whose bounds are tens of seconds. Running
/// it inline on the ingest task is what starved ILP: `handle_ilp_connection`
/// awaits the flush inside its `select!`, so for the whole of that chain the
/// connection polls neither the socket-read branch nor the coalescing timer,
/// and no subsequent batch is dispatched at all.
///
/// It therefore runs on its own task and is deliberately NOT awaited. That
/// costs no durability: the Calvin write above is already committed, and the
/// projection is rebuildable and self-healing — every ILP batch re-supplies its
/// measurement's full field set, so a merge skipped because the slot was busy
/// is re-attempted by the next batch. Failures stay loud in the log, exactly as
/// they were when this ran inline.
pub(crate) fn spawn_schema_projection_merge(
    state: &Arc<SharedState>,
    database_id: DatabaseId,
    tenant_id: TenantId,
    groups: Vec<IlpMeasurementBatch>,
) {
    // Bound the permit to `'static` explicitly: it is moved into the merge
    // task and must outlive this frame.
    let slot: &'static Semaphore = &SCHEMA_PROJECTION_SLOT;
    let Ok(permit) = slot.try_acquire() else {
        debug!(
            measurements = groups.len(),
            "skipping ILP catalog schema projection: a merge is already in flight"
        );
        return;
    };
    let state = Arc::clone(state);
    tokio::spawn(async move {
        // Held for the whole merge so the next batch's `try_acquire` observes
        // a busy slot rather than queueing another merge.
        let _permit = permit;
        for group in groups {
            match crate::control::catalog_entry::merge_collection_fields_replicated(
                &state,
                database_id,
                tenant_id.as_u64(),
                &group.measurement,
                group.catalog_time_column.as_ref(),
                &group.catalog_fields,
            )
            .await
            {
                Ok(_) => {}
                // This is a rebuildable control-plane projection. The data
                // commit is already durable, so logging is required but
                // retrying the client request will risk a duplicate write.
                Err(error) => warn!(
                    collection = %group.measurement,
                    error = %error,
                    "failed to merge ILP catalog schema projection after committed Calvin write"
                ),
            }
        }
    });
}

/// Inner dispatch logic for ILP batch (separated for clean quota bookkeeping).
async fn flush_ilp_batch_inner(
    state: &Arc<SharedState>,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    peer_addr: &str,
    groups: Vec<IlpMeasurementBatch>,
) -> crate::Result<u64> {
    let tenant_id = identity.tenant_id;
    let total_rows = preflighted_row_count(&groups)?;
    let mut tasks = build_ilp_calvin_tasks(tenant_id, database_id, &groups)?;

    // This transport builds its physical tasks itself instead of going through
    // the SQL planner, so it has to run the planner's row-level-security pass
    // over them explicitly — without this the line-protocol listener will be a
    // way to write rows a write policy forbids, with the same identity and the
    // same collection that `INSERT` refuses. The resolved scope is the same one
    // the metering pass below uses, so the policy is evaluated for exactly the
    // principal this batch is billed and audited as.
    //
    // It runs BEFORE `authorize_task_set` and before dispatch: the pass mutates
    // the tasks (it compiles the write predicate onto each `Ingest`), and an
    // authorized task set is what gets dispatched, so injecting afterwards
    // will dispatch the un-injected copies.
    //
    // Resolved against the sender's real address like the admission scope
    // above, so a `WHEN`/`REQUIRE IP` scope grant contributes to `$auth.*`
    // here — an RLS policy or metering rule keyed on such a grant must not
    // read differently on this transport than it does on a planned `INSERT`.
    let scope =
        ClientRequestScope::for_database(identity, state.auth_stores(), database_id, peer_addr)?
            .into_resolved_scope();
    crate::control::planner::rls_injection::inject_rls(
        &mut tasks,
        &state.rls,
        state.credentials.catalog(),
        scope.auth(),
    )?;
    {
        let cache = crate::control::security::auth_fence::permission_view(state, tenant_id).await?;
        let mut perm_result = Ok(());
        for task in &mut tasks {
            perm_result =
                crate::control::planner::rls_injection::inject_permission_tree_for_single_plan(
                    task.tenant_id.as_u64(),
                    task.database_id,
                    &mut task.plan,
                    &cache,
                    scope.auth(),
                );
            if perm_result.is_err() {
                break;
            }
        }
        drop(cache);
        perm_result?;
    }

    // A spent hard quota refuses the batch before any of it is staged. The
    // charge below runs once the atomic Calvin write has committed, so it can
    // never be where a cap blocks anything. Checked across every measurement
    // in the batch, because the batch commits atomically: admitting part of
    // it is not an option the write path offers.
    if state.metering_config.enabled {
        for task in &tasks {
            let info = PlanMeteringInfo::extract(&task.plan);
            crate::control::server::shared::quota_admission::admit_quota_for_dispatch(
                state, &scope, &info,
            )?;
        }
    }

    let emitter = ArcAuditEmitter(Arc::clone(&state.audit));
    let authorized =
        authorize_task_set(identity, &tasks, &state.permissions, &state.roles, &emitter)
            .map_err(crate::Error::from)?;
    // The leases gate the batch on a drained collection and live until the
    // batch's Calvin write commits.
    let _leases = acquire_batch_write_leases(state, &tasks).await?;

    // Each measurement resolves to the rows it stores before the batch is
    // sequenced. The lines a resolve rejected never land, so the batch
    // reports the rows it stored, not the lines it received.
    let submitted: Vec<PhysicalTask> = authorized
        .into_tasks()
        .into_iter()
        .map(|task| task.into_physical_task())
        .collect();
    let submitted =
        match crate::control::write_resolve::resolve_tasks_for_log(state, &submitted).await? {
            Some(resolved) => resolved,
            None => submitted,
        };
    // One Calvin submit stages every measurement and makes the TransactionRedo
    // the sole durability record; no per-measurement WAL or direct dispatch can
    // race ahead of a later measurement failure.
    let applied = dispatch_strict_atomic_tasks_to_calvin(
        state,
        &submitted,
        tenant_id,
        TxnDispatchPosition::Autocommit,
        TxnReads::none(),
        None,
        TxnProvenance::client(identity.role_names()),
    )
    .await?;
    let rejected = rejected_lines_of(&submitted, applied.as_ref())?;

    // Metered here, once the whole batch's atomic Calvin write has already
    // committed: one usage event per measurement (= one dispatched
    // `PhysicalTask`), each with that measurement's own row count. ILP is
    // deliberately exempt from the query-cost RATE LIMITER
    // (`check_blacklist_and_status` above skips it entirely — ILP's
    // sustained high-volume traffic shape doesn't fit the query cost
    // table), but that is orthogonal to metering: this is real,
    // tenant-attributable write work and must be billed like any other.
    // `tasks` and `groups` are built 1:1 from the same preflighted list
    // (`build_ilp_calvin_tasks` iterates `groups` in order), so zipping
    // them pairs each task with the row count it actually carried.
    if state.metering_config.enabled {
        for (task, group) in tasks.iter().zip(groups.iter()) {
            let info = PlanMeteringInfo::extract(&task.plan);
            let rows = u64::try_from(group.raw_lines.len()).ok();
            meter_dispatch(state, &scope, &info, rows);
        }
    }

    // Timeseries owns authoritative schema. Catalog fields are a rebuildable
    // control-plane projection; update failures are loud but cannot turn an
    // already committed Calvin write into a retryable client failure.
    //
    // The merge goes through the replicated metadata path, never a local
    // catalog write: the projection lives inside the replicated collection
    // descriptor, and mutating that record in place will leave this node's
    // copy no longer byte-equal to the replicated entry at the same descriptor
    // version — which wedges the metadata applier on the next replay. That path
    // is synchronous and slow, so it runs off this task entirely.
    spawn_schema_projection_merge(state, database_id, tenant_id, groups);
    Ok(total_rows.saturating_sub(rejected))
}

/// Take the descriptor write lease of every task in the batch.
///
/// A collection under drain refuses its lease as `RetryableSchemaChanged`.
/// The refusal comes before anything is sequenced, so the whole acquisition
/// is retried until the drain ends. An ILP client gets no ack and cannot
/// retry, so the flush waits as long as a DDL drain can last. Each attempt
/// reads the descriptor version afresh and reuses the same tasks, so a retry
/// never stages a row twice. A failed attempt drops every lease it took. The
/// Calvin submission stays outside this unit, because its outcome can be
/// ambiguous.
async fn acquire_batch_write_leases(
    state: &SharedState,
    tasks: &[PhysicalTask],
) -> crate::Result<Vec<QueryLeaseScope>> {
    retry_on_schema_change(
        DrainWait::until(state, StatementDeadline::after(DEFAULT_DRAIN_TIMEOUT)),
        move || async move {
            let mut leases = Vec::with_capacity(tasks.len());
            for task in tasks {
                leases
                    .push(write_lease(state, task.tenant_id, task.database_id, &task.plan).await?);
            }
            Ok::<_, crate::Error>(leases)
        },
    )
    .await
}

/// The lines the batch did not store. Each measurement's resolve rejected
/// some lines, and its install rejected those plus the rows that conflict
/// with the schema at its log position. The install's count wins for each
/// collection the apply reports.
fn rejected_lines_of(
    submitted: &[PhysicalTask],
    applied: Option<&crate::bridge::envelope::Response>,
) -> crate::Result<u64> {
    let mut by_collection: std::collections::BTreeMap<String, u64> =
        std::collections::BTreeMap::new();
    for task in submitted {
        if let PhysicalPlan::Timeseries(TimeseriesOp::Ingest { collection, .. }) = &task.plan {
            let rejected = crate::control::write_resolve::rejected_lines(&task.plan)?;
            let held = by_collection
                .entry(collection.as_str().to_owned())
                .or_default();
            *held = held.saturating_add(rejected);
        }
    }
    let installed = applied.and_then(|response| {
        crate::engine::timeseries::install_counts::TsInstallCounts::from_payload(
            response.payload.as_bytes(),
        )
    });
    if let Some(installed) = installed {
        for (collection, (_, rejected)) in installed.by_collection() {
            let held = by_collection.entry(collection).or_default();
            *held = (*held).max(rejected);
        }
    }
    Ok(by_collection
        .values()
        .fold(0u64, |total, rejected| total.saturating_add(*rejected)))
}

fn preflighted_row_count(groups: &[IlpMeasurementBatch]) -> crate::Result<u64> {
    groups.iter().try_fold(0u64, |total, group| {
        u64::try_from(group.raw_lines.len())
            .ok()
            .and_then(|count| total.checked_add(count))
            .ok_or(crate::Error::BadRequest {
                detail: "ILP row count exceeds protocol limit".into(),
            })
    })
}

/// Convert canonical preflight groups into one deterministic Calvin task each.
fn build_ilp_calvin_tasks(
    tenant_id: TenantId,
    database_id: DatabaseId,
    groups: &[IlpMeasurementBatch],
) -> crate::Result<Vec<PhysicalTask>> {
    groups
        .iter()
        .map(|group| {
            let payload = zerompk::to_msgpack_vec(&group.raw_lines).map_err(|error| {
                crate::Error::Serialization {
                    format: "msgpack".into(),
                    detail: format!("failed to encode canonical ILP lines: {error}"),
                }
            })?;
            let surrogates = (1..=group.raw_lines.len())
                .map(|row| {
                    u32::try_from(row)
                        .map(Surrogate::new)
                        .map_err(|_| crate::Error::BadRequest {
                            detail: "ILP measurement row count exceeds u32 overlay-token limit"
                                .into(),
                        })
                })
                .collect::<crate::Result<Vec<_>>>()?;
            Ok(PhysicalTask {
                tenant_id,
                database_id,
                vshard_id: nodedb_types::CollectionKey::from_bare(database_id, &group.measurement)
                    .vshard(),
                plan: PhysicalPlan::Timeseries(TimeseriesOp::Ingest {
                    collection: nodedb_types::QualifiedCollection::new(
                        database_id,
                        &group.measurement,
                    ),
                    payload,
                    format: "ilp-msgpack".into(),
                    wal_lsn: None,
                    surrogates,
                    provenance: None,
                    // Filled by `inject_rls` in `flush_ilp_batch_inner`, which
                    // runs over these tasks before they are authorized or
                    // dispatched. Left empty here so this builder stays a pure
                    // function of the preflighted batch.
                    rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
                    // The line-protocol listener answers with an ingest ack, not
                    // a row set — there is no SQL statement behind it to carry a
                    // projection, and so no rows whose visibility needs gating.
                    returning: None,
                    rls_filters: Vec::new(),
                }),
                post_set_op: PostSetOp::None,
                txn_id: None,
            })
        })
        .collect()
}

#[cfg(test)]
#[path = "dispatch_tests.rs"]
mod tests;
