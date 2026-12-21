// SPDX-License-Identifier: BUSL-1.1

//! The dispatch core: resolves Exchange data-movement nodes, then hands the
//! plan to the shared Control-Plane write funnel (`submit_write`), which owns
//! write admission, the WAL append, the enqueue, and the response collect.

use futures::future::BoxFuture;

use crate::bridge::envelope::{PhysicalPlan, RequestStream, Response};
use crate::control::server::shared::clone_write::CloneCheckedTask;
use crate::control::server::shared::session::connection_stream;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId, TraceId, VShardId};

use super::minted::RecordOwner;
use super::submit_write::{
    ChangeFeedOwner, SubmitWrite, WalDurability, WriteOrdering, submit_write,
};
use super::types::{AutocommitWrite, DataPlaneDispatch, ReadRoute, WriteDispatch};
use crate::control::server::exchange::ReadRequester;

/// Dispatch a clone-checked, capability-bearing external task to the Data Plane.
///
/// The read route: it appends no WAL record. A write whose caller owns no
/// record for it goes through `dispatch_authorized_durable_write`, or
/// `dispatch_authorized_task_by_class` where one call site carries both.
pub async fn dispatch_authorized_to_data_plane(
    shared: &SharedState,
    checked: CloneCheckedTask,
    trace_id: TraceId,
) -> crate::Result<Response> {
    // The write lease lives until the dispatch returns its outcome.
    let (authorized, _lease) = checked.into_parts();
    let user_roles = authorized.identity().role_names();
    let requester = Some(ReadRequester::for_statement(authorized.identity()));
    let task = authorized.into_physical_task();
    dispatch_to_data_plane_inner(
        shared,
        DataPlaneDispatch {
            tenant_id: task.tenant_id,
            database_id: task.database_id,
            vshard_id: task.vshard_id,
            stream: connection_stream::current(),
            plan: task.plan,
            trace_id,
            event_source: crate::event::EventSource::User,
            txn_id: task.txn_id,
            user_roles,
            durability: WalDurability::CallerSupplied {
                wal_lsn: None,
                resolved_now_ms: None,
                minted: None,
                system_ordinal: None,
            },
            change_feed: ChangeFeedOwner::LocalApply,
            read_route: ReadRoute::Owned,
            requester,
        },
    )
    .await
}

/// Dispatch a clone-checked, capability-bearing external autocommit write.
pub async fn dispatch_authorized_autocommit_write(
    shared: &SharedState,
    checked: CloneCheckedTask,
    trace_id: TraceId,
) -> crate::Result<Response> {
    // The write lease lives until the dispatch returns its outcome.
    let (authorized, _lease) = checked.into_parts();
    let user_roles = authorized.identity().role_names();
    let requester = Some(ReadRequester::for_statement(authorized.identity()));
    let task = authorized.into_physical_task();
    dispatch_to_data_plane_inner(
        shared,
        DataPlaneDispatch {
            tenant_id: task.tenant_id,
            database_id: task.database_id,
            vshard_id: task.vshard_id,
            stream: connection_stream::current(),
            plan: task.plan,
            trace_id,
            event_source: crate::event::EventSource::User,
            txn_id: task.txn_id,
            user_roles,
            durability: WalDurability::AppendHere {
                now_override: None,
                apply_key: 0,
                commit_hlc: None,
                change_position: None,
                system_ordinal: None,
                config_pins: None,
            },
            change_feed: ChangeFeedOwner::LocalApply,
            read_route: ReadRoute::Owned,
            requester,
        },
    )
    .await
}

/// Dispatch a capability-bearing external autocommit write with an explicit
/// event source.
///
/// Same durability contract as [`dispatch_authorized_autocommit_write`] — the
/// funnel mints the redo under the write-admission guard and the durable-at-ack
/// barrier covers it — but the write is tagged with the caller's event source so
/// a synced write does not re-fire AFTER triggers on the receiving node.
pub(crate) async fn dispatch_authorized_autocommit_write_with_source(
    shared: &SharedState,
    checked: CloneCheckedTask,
    trace_id: TraceId,
    event_source: crate::event::EventSource,
) -> crate::Result<Response> {
    // The write lease lives until the dispatch returns its outcome.
    let (authorized, _lease) = checked.into_parts();
    let user_roles = authorized.identity().role_names();
    let requester = Some(ReadRequester::for_statement(authorized.identity()));
    let task = authorized.into_physical_task();
    dispatch_to_data_plane_inner(
        shared,
        DataPlaneDispatch {
            tenant_id: task.tenant_id,
            database_id: task.database_id,
            vshard_id: task.vshard_id,
            stream: connection_stream::current(),
            plan: task.plan,
            trace_id,
            event_source,
            txn_id: task.txn_id,
            user_roles,
            durability: WalDurability::AppendHere {
                now_override: None,
                apply_key: 0,
                commit_hlc: None,
                change_position: None,
                system_ordinal: None,
                config_pins: None,
            },
            change_feed: ChangeFeedOwner::LocalApply,
            read_route: ReadRoute::Owned,
            requester,
        },
    )
    .await
}

/// Dispatch a trusted internal physical plan to the Data Plane and await the response.
///
/// Creates a request envelope, registers with the tracker for correlation,
/// dispatches via the SPSC bridge, and awaits the response with a timeout.
pub(crate) async fn dispatch_to_data_plane(
    shared: &SharedState,
    tenant_id: TenantId,
    database_id: DatabaseId,
    vshard_id: VShardId,
    plan: PhysicalPlan,
    trace_id: TraceId,
) -> crate::Result<Response> {
    dispatch_to_data_plane_with_source(
        shared,
        tenant_id,
        database_id,
        vshard_id,
        plan,
        trace_id,
        crate::event::EventSource::User,
    )
    .await
}

/// Dispatch a physical plan to the Data Plane with an explicit event source.
///
/// Trigger-generated writes pass `EventSource::Trigger` so the Data Plane
/// emits WriteEvents with the correct source tag (preventing cascade
/// re-triggering in the Event Plane).
pub(crate) async fn dispatch_to_data_plane_with_source(
    shared: &SharedState,
    tenant_id: TenantId,
    database_id: DatabaseId,
    vshard_id: VShardId,
    plan: PhysicalPlan,
    trace_id: TraceId,
    event_source: crate::event::EventSource,
) -> crate::Result<Response> {
    dispatch_to_data_plane_inner(
        shared,
        DataPlaneDispatch {
            tenant_id,
            database_id,
            vshard_id,
            // A statement's internal plumbing keeps its connection's stream.
            stream: connection_stream::current(),
            plan,
            trace_id,
            event_source,
            txn_id: None,
            // Trusted internal plumbing writes as no user.
            user_roles: Vec::new(),
            // The caller (trigger / sync / internal funnel) owns durability on its
            // own path; the funnel does not append here.
            durability: WalDurability::CallerSupplied {
                wal_lsn: None,
                resolved_now_ms: None,
                minted: None,
                system_ordinal: None,
            },
            // Trusted internal plumbing: reads, maintenance, and node-local
            // state. It publishes no change event.
            change_feed: ChangeFeedOwner::Unowned,
            read_route: ReadRoute::Owned,
            // Trusted internal plumbing runs for no user.
            requester: None,
        },
    )
    .await
}

/// Dispatch a write to the Data Plane carrying the WAL LSN allocated for it.
///
/// Used by autocommit write endpoints that call `wal_append_if_write` and then
/// dispatch: the returned LSN is stamped onto the `Request` so the Data Plane
/// notes the committed write as applied. The write's
/// identity and LSN travel in a [`WriteDispatch`] to keep the argument list
/// short; `wal_lsn` is `None` when the write was WAL-bypassed (e.g.
/// `timeseries` `wal=false`). `resolved_now_ms` carries the wall-clock instant
/// the Control Plane resolved for a TTL-bearing KV write's `expire_at_ms` — see
/// [`WriteDispatch::resolved_now_ms`].
pub(crate) async fn dispatch_trusted_internal_write_to_data_plane(
    shared: &SharedState,
    write: WriteDispatch,
) -> crate::Result<Response> {
    let WriteDispatch {
        tenant_id,
        database_id,
        vshard_id,
        plan,
        trace_id,
        event_source,
        txn_id,
        wal_lsn,
        resolved_now_ms,
        minted,
        system_ordinal,
    } = write;
    dispatch_to_data_plane_inner(
        shared,
        DataPlaneDispatch {
            tenant_id,
            database_id,
            vshard_id,
            stream: connection_stream::current(),
            plan,
            trace_id,
            event_source,
            txn_id,
            // A trusted internal write is made by no user.
            user_roles: Vec::new(),
            // Caller pre-appended and supplied `wal_lsn`: the funnel must not
            // append again.
            durability: WalDurability::CallerSupplied {
                wal_lsn,
                resolved_now_ms,
                minted,
                system_ordinal,
            },
            change_feed: ChangeFeedOwner::LocalApply,
            read_route: ReadRoute::Owned,
            // A trusted internal write runs for no user.
            requester: None,
        },
    )
    .await
}

/// Dispatch a write that replays a WAL record this node already applied
/// the effects of once: the record is durable, and its change events were
/// published when it first applied. It publishes none.
pub(crate) async fn dispatch_replayed_write_to_data_plane(
    shared: &SharedState,
    write: WriteDispatch,
) -> crate::Result<Response> {
    let WriteDispatch {
        tenant_id,
        database_id,
        vshard_id,
        plan,
        trace_id,
        event_source,
        txn_id,
        wal_lsn,
        resolved_now_ms,
        minted,
        system_ordinal,
    } = write;
    dispatch_to_data_plane_inner(
        shared,
        DataPlaneDispatch {
            tenant_id,
            database_id,
            vshard_id,
            // A replay orders against no client connection.
            stream: RequestStream::Internal,
            plan,
            trace_id,
            event_source,
            txn_id,
            // A replayed record was judged when it first applied.
            user_roles: Vec::new(),
            durability: WalDurability::CallerSupplied {
                wal_lsn,
                resolved_now_ms,
                minted,
                system_ordinal,
            },
            read_route: ReadRoute::Owned,
            change_feed: ChangeFeedOwner::Unowned,
            // A replayed write runs for no user.
            requester: None,
        },
    )
    .await
}

/// Dispatch an autocommit write whose WAL append the funnel performs *under the
/// write-admission guard*, immediately before the enqueue.
///
/// This is the entry point for single-node local writes that own their own
/// autocommit durability (the native SQL / direct-op boot path, HTTP query,
/// RESP KV write, protocol-neutral INSERT/UPSERT). The WAL LSN must be minted
/// after admission and right before the dispatcher enqueue so that WAL-LSN order
/// equals Data-Plane apply order per key; performing the append inside the
/// funnel (rather than at the caller, before admission) is what closes that
/// ordering gap. `wal_lsn` / `resolved_now_ms` are therefore *not* caller
/// inputs — the funnel resolves them.
pub(crate) async fn dispatch_autocommit_write(
    shared: &SharedState,
    write: AutocommitWrite,
) -> crate::Result<Response> {
    let AutocommitWrite {
        tenant_id,
        database_id,
        vshard_id,
        stream,
        plan,
        trace_id,
        event_source,
        txn_id,
        user_roles,
    } = write;
    // The write carries its roles, not its identity: the requester is named
    // by those roles.
    let requester = Some(ReadRequester::for_roles(user_roles.clone()));
    dispatch_to_data_plane_inner(
        shared,
        DataPlaneDispatch {
            tenant_id,
            database_id,
            vshard_id,
            stream,
            plan,
            trace_id,
            event_source,
            txn_id,
            user_roles,
            // The funnel appends the WAL record under the admission guard right
            // before enqueue and stamps the minted LSN onto the `Request`.
            durability: WalDurability::AppendHere {
                now_override: None,
                apply_key: 0,
                commit_hlc: None,
                change_position: None,
                system_ordinal: None,
                config_pins: None,
            },
            change_feed: ChangeFeedOwner::LocalApply,
            read_route: ReadRoute::Owned,
            requester,
        },
    )
    .await
}

/// [`dispatch_step`] behind a boxed future.
///
/// Every Data Plane dispatch passes this funnel: protocol writes, the
/// transaction route, clone copy-ups, the gateway's local leg, and the sync
/// and array inbound handlers. Under it sit Exchange resolution, the
/// cross-node gather, the array coordinator and the write funnel. Unboxed,
/// that chain nests inside every caller's future and overflows the
/// compiler's layout depth limit. The box ends it at this shared node.
pub(super) fn dispatch_to_data_plane_inner(
    shared: &SharedState,
    params: DataPlaneDispatch,
) -> BoxFuture<'_, crate::Result<Response>> {
    Box::pin(dispatch_step(shared, params))
}

async fn dispatch_step(shared: &SharedState, params: DataPlaneDispatch) -> crate::Result<Response> {
    if crate::control::server::shared::session::ddl_buffer::has_pending_local_registrations() {
        crate::control::server::shared::session::ddl_buffer::flush_pending_local_registrations(
            shared,
        )
        .await?;
    }
    let DataPlaneDispatch {
        tenant_id,
        database_id,
        vshard_id,
        stream,
        plan,
        trace_id,
        event_source,
        txn_id,
        user_roles,
        mut durability,
        read_route,
        change_feed,
        requester,
    } = params;
    let owner = RecordOwner {
        tenant_id,
        database_id,
        vshard_id,
    };
    let mut spill_guard = crate::control::server::exchange::PlanSpillGuard::new(
        std::sync::Arc::clone(&shared.spill_quota),
    );
    // A write that carries its own records is never a query. Only a query
    // plan holds Exchange nodes, and resolving one fans it out to the cores,
    // so a record-carrying query will reach the cores before any close.
    let plan = if durability.has_minted() {
        if matches!(plan, PhysicalPlan::Query(_)) {
            if let Some(minted) = durability.take_minted() {
                minted.cancel(&shared.wal, owner, 0).await?;
            }
            return Err(crate::Error::Internal {
                detail: "a write carrying WAL records reached the funnel as a query plan; \
                         nothing was dispatched"
                    .into(),
            });
        }
        plan
    } else {
        // Resolve any Exchange data-movement nodes before dispatch: a
        // root-level Gather fans the child to all cores and returns the merged
        // response here. A Broadcast join child is gathered and embedded so
        // the plan reaching a core is self-contained. Plans with no Exchange
        // node pass through unchanged. Catalog materialization is
        // identity-scoped and already done upstream on the pgwire and native
        // paths. Thread `txn_id` through so callers executing inside a session
        // transaction (e.g. MATCH node-property fetches) observe staged writes.
        // An owned read (COPY, cursors, view refresh, constraint subqueries)
        // is strong, so every leg confirms.
        let resolved = crate::control::server::exchange::resolve_exchange_in_plan(
            shared,
            plan,
            crate::control::server::exchange::ReadScope {
                database_id,
                tenant_id,
                trace_id,
                txn_id,
                linearizable: read_route == ReadRoute::Owned,
                requester: requester.as_ref(),
                allow_local_spill: true,
            },
        )
        .await?;
        match resolved {
            crate::control::server::exchange::Resolved::Plan(p, _)
                if read_route == ReadRoute::Owned =>
            {
                spill_guard.collect_from_plan(&p);
                let scope = super::owner_read::OwnedReadScope {
                    tenant_id,
                    database_id,
                    vshard_id,
                    trace_id,
                    txn_id,
                    linearizable: true,
                };
                match super::owner_read::route_owned_read(shared, scope, *p).await? {
                    super::owner_read::OwnedRead::Local(plan) => *plan,
                    super::owner_read::OwnedRead::Served(response) => return Ok(response),
                }
            }
            crate::control::server::exchange::Resolved::Plan(p, _) => {
                spill_guard.collect_from_plan(&p);
                *p
            }
            crate::control::server::exchange::Resolved::Gathered(
                resp,
                _shard_watermarks,
                _shuffle_reads,
            ) => return Ok(resp),
            // Internal funnel callers want one merged `Response`, not a lazy
            // stream.
            crate::control::server::exchange::Resolved::Stream(s) => {
                return crate::control::server::exchange::gather::stream_to_response(s).await;
            }
        }
    };

    submit_write(
        shared,
        SubmitWrite {
            tenant_id,
            database_id,
            vshard_id,
            stream,
            plan,
            trace_id,
            event_source,
            txn_id,
            // Internal / autocommit funnel: no session user to attribute.
            user_id: None,
            user_roles,
            durability,
            ordering: WriteOrdering::Gate,
            // Each entry point declares whether its writes publish.
            change_feed,
        },
    )
    .await
    .map(|outcome| outcome.response)
}

#[cfg(test)]
#[path = "dispatch_tests.rs"]
mod tests;
