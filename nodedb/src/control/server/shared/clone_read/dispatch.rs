// SPDX-License-Identifier: BUSL-1.1

//! Authorize, dispatch, and merge one clone CoW read: the augmented set
//! (target task + every source-side task the chain walk produced) is
//! authorized together — the source tasks are derived here and were never
//! part of the caller's own pre-authorized task list — dispatched to the
//! Data Plane, then merged into one `Response` with tombstoned source rows,
//! and source rows whose primary key the target holds, filtered out.

use std::collections::HashSet;

use crate::bridge::envelope::Response;
use crate::control::local_dispatch::reject_data_plane_error;
use crate::control::security::audit::AuditEmitter;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::permission::PermissionStore;
use crate::control::security::role::RoleStore;
use crate::control::server::dispatch_utils::dispatch_to_data_plane_with_txn;
use crate::control::server::response_shape::kv::{
    apply_kv_wrap_for_state, kv_schema_for_collection,
};
use crate::control::server::response_shape::types::{PlanKind, describe_plan};
use crate::control::server::shared::authorization::authorize_task_set;
use crate::control::server::shared::plan_util::extract_collection;
use crate::control::state::SharedState;
use crate::types::TraceId;
use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

use super::kv_read::{SourceRows, source_rows};
use super::kv_scan::{KvScanTail, read_kv_scans_as_envelopes, unwrap_envelopes_with_shape};
use super::merge::{
    filter_source_rows, merge_msgpack_arrays, unwrap_single_row, wrap_single_map_as_array,
};
use super::shadow::{drop_shadowed_rows, plain_row_scan, row_keys};

/// Inputs for [`dispatch_augmented`] — one struct because the augmented
/// read needs everything the authorizer and the dispatcher each need, which
/// exceeds a readable positional argument count.
pub(super) struct DispatchAugmentedParams<'a> {
    pub state: &'a SharedState,
    pub identity: &'a AuthenticatedIdentity,
    pub permissions: &'a PermissionStore,
    pub roles: &'a RoleStore,
    pub emitter: &'a dyn AuditEmitter,
    pub target_task: PhysicalTask,
    pub source_tasks: Vec<PhysicalTask>,
    pub target_collection_key: &'a str,
}

/// Authorize, dispatch, and merge `target_task` with every task in
/// `source_tasks`, filtering rows tombstoned or superseded-by-copy-up in
/// `target_collection_key`.
pub(super) async fn dispatch_augmented(
    params: DispatchAugmentedParams<'_>,
) -> crate::Result<Response> {
    let DispatchAugmentedParams {
        state,
        identity,
        permissions,
        roles,
        emitter,
        target_task,
        source_tasks,
        target_collection_key,
    } = params;
    // The caller's own shaping keys on this same classifier and expects a
    // bare row for `SingleDocument` — the merge below works in arrays.
    let target_plan_kind = describe_plan(&target_task.plan);

    let mut augmented: Vec<PhysicalTask> = Vec::with_capacity(1 + source_tasks.len());
    augmented.push(target_task.clone());
    augmented.extend(source_tasks.iter().cloned());
    let _authorized_augmented =
        authorize_task_set(identity, &augmented, permissions, roles, emitter)
            .map_err(crate::Error::from)?;

    let trace_id = TraceId::ZERO;
    let (tenant_id, database_id) = (target_task.tenant_id, target_task.database_id);

    // Every side of a plain KV scan reads as envelopes, named by the real
    // key. The scan's relational tail runs on the merged rows.
    let (target_task, source_tasks, kv_tail) =
        read_kv_scans_as_envelopes(target_task, source_tasks)?;

    let row_scan = plain_row_scan(&target_task.plan);
    let declared_primary_key = match row_scan {
        Some(_) => collection_primary_key(state, &target_task)?,
        None => None,
    };
    let target_plan = row_scan.map(|_| target_task.plan.clone());
    let target_resp = dispatch_one(state, target_task, trace_id).await?;
    reject_data_plane_error(&target_resp)?;

    // Suppressed source surrogates: tombstones plus copy-ups (a copy-up
    // leaves the superseded source row in place, so merging it back will
    // double it). Each catalog handle is a temporary, dropped before the
    // next `.await`, so nothing non-`Send` is held across a suspend point.
    let mut tombstoned = state
        .credentials
        .catalog()
        .list_clone_tombstones(target_collection_key)?;
    tombstoned.extend(
        state
            .credentials
            .catalog()
            .list_clone_copyups(target_collection_key)?,
    );
    let mut kv_tombstoned = state
        .credentials
        .catalog()
        .list_kv_clone_tombstones(target_collection_key)?;
    // A read inside a transaction also hides the source rows the
    // transaction's own buffered tombstones and copy-ups hide.
    let buffered = crate::control::server::shared::session::ddl_buffer::buffered_clone_suppressions(
        target_collection_key,
    );
    tombstoned.extend(buffered.surrogates);
    kv_tombstoned.extend(buffered.kv_keys);

    // A plain row scan also hides every source row whose primary key a target
    // row holds, with or without its mapping or tombstone.
    let shadowed = match (row_scan, &target_plan) {
        (Some(shape), Some(plan)) => row_keys(
            shape,
            plan,
            target_resp.payload.as_ref(),
            declared_primary_key.as_deref(),
        )?,
        _ => HashSet::new(),
    };

    // A point read the target answers is final. Its bytes can be any stored
    // value, a msgpack array among them, so they are not reshaped.
    if matches!(target_plan_kind, PlanKind::SingleDocument)
        && kv_tail.is_none()
        && !target_resp.payload.is_empty()
    {
        return Ok(target_resp);
    }

    let mut merged_payload = wrap_single_map_as_array(target_resp.payload.as_ref().to_vec());

    for source_task in source_tasks {
        if point_read_surrogate(&source_task.plan).is_some_and(|s| tombstoned.contains(&s)) {
            continue;
        }
        let rows = source_rows(&source_task.plan)?;
        // A KV point read is named by its plan key, so a tombstoned or
        // shadowed one is skipped before it reads.
        if let SourceRows::KvPoint(key) = rows {
            let key = String::from_utf8_lossy(key);
            if kv_tombstoned.contains(key.as_ref()) || shadowed.contains(key.as_ref()) {
                continue;
            }
        }
        let source_resp = dispatch_one(state, source_task.clone(), trace_id).await?;
        reject_data_plane_error(&source_resp)?;

        // KvOp::Get: inject the primary key field for projection/column checks.
        let normalized_payload = apply_kv_wrap_for_state(
            state,
            source_task.tenant_id,
            &source_task.plan,
            source_resp.payload.as_ref(),
            source_resp.status != crate::bridge::envelope::Status::NotFound,
        )?;
        // KvOp::Get responses arrive as a single map; normalize to a
        // 1-element array so tombstone filters and merge work uniformly.
        let normalized_payload = wrap_single_map_as_array(normalized_payload);
        let source_payload = filter_source_rows(
            rows,
            normalized_payload,
            &tombstoned,
            &kv_tombstoned,
            target_collection_key,
        )?;

        let source_payload = match row_scan {
            Some(shape) => drop_shadowed_rows(
                shape,
                &source_payload,
                declared_primary_key.as_deref(),
                &shadowed,
            )
            .ok_or_else(|| crate::Error::Storage {
                engine: "clone_merge".into(),
                detail: format!(
                    "source rows of '{target_collection_key}' are not a msgpack array \
                     (len={})",
                    source_payload.len()
                ),
            })?,
            None => source_payload,
        };

        merged_payload = merge_msgpack_arrays(&merged_payload, &source_payload)?;
    }

    if let Some(tail) = kv_tail {
        let schema = kv_schema_for_collection(state, tenant_id, &tail.collection);
        let shape = schema
            .as_ref()
            .map(nodedb_query::msgpack_scan::kv_row_shape_from_schema)
            .unwrap_or_default();
        let rows = unwrap_envelopes_with_shape(&merged_payload, shape)?;
        merged_payload = apply_kv_tail(state, tenant_id, database_id, tail, rows).await?;
    }

    // A point read merges to at most one row; the target's row (pushed
    // first) wins if somehow more than one survived.
    if matches!(target_plan_kind, PlanKind::SingleDocument) {
        merged_payload = unwrap_single_row(merged_payload);
    }

    let status = if !merged_payload.is_empty() {
        crate::bridge::envelope::Status::Ok
    } else {
        target_resp.status
    };
    Ok(Response {
        status,
        payload: merged_payload.into(),
        ..target_resp
    })
}

/// Build a synthetic empty `Response` for a query whose time predates the
/// clone's creation.
pub(super) fn empty_response(state: &SharedState) -> Response {
    use crate::bridge::envelope::{Payload, Status};
    Response {
        request_id: state.next_request_id(),
        status: Status::Ok,
        attempt: 1,
        partial: false,
        payload: Payload::empty(),
        watermark_lsn: crate::types::Lsn::ZERO,
        error_code: None,
        stage_vote: None,
        read_vshards: crate::types::ReadShards::new(),
        write_set: Vec::new(),
        read_surrogates: None,
    }
}

/// Dispatch one task under the transaction it carries. The target task is the
/// caller's own, so it reads that transaction's staged target writes: its
/// copy-ups and inserts. A source task carries no transaction: a write
/// through the clone never stages into the source.
async fn dispatch_one(
    state: &SharedState,
    task: PhysicalTask,
    trace_id: TraceId,
) -> crate::Result<Response> {
    dispatch_to_data_plane_with_txn(
        state,
        task.tenant_id,
        task.database_id,
        task.vshard_id,
        task.plan,
        trace_id,
        task.txn_id,
    )
    .await
}

/// Apply a plain KV scan's tail to its merged `rows`, plain row maps. An
/// empty tail returns the rows as they are.
async fn apply_kv_tail(
    state: &SharedState,
    tenant_id: nodedb_types::TenantId,
    database_id: nodedb_types::DatabaseId,
    tail: KvScanTail,
    rows: Vec<u8>,
) -> crate::Result<Vec<u8>> {
    if tail.is_empty() {
        return Ok(rows);
    }
    // The tail reads no collection, so it runs on the coordinator's vShard.
    let task = PhysicalTask {
        tenant_id,
        vshard_id: nodedb_types::CollectionKey::from_bare(database_id, "").vshard(),
        database_id,
        plan: tail.into_plan(rows),
        post_set_op: PostSetOp::None,
        txn_id: None,
    };
    let response = dispatch_one(state, task, TraceId::ZERO).await?;
    reject_data_plane_error(&response)?;
    Ok(response.payload.as_ref().to_vec())
}

/// The clone collection's declared primary key column, `None` for the default
/// `id`. Target and source share it: a clone copies the source's descriptor.
fn collection_primary_key(
    state: &SharedState,
    task: &PhysicalTask,
) -> crate::Result<Option<String>> {
    let Some(qualified) = extract_collection(&task.plan) else {
        return Ok(None);
    };
    let key = nodedb_types::CollectionKey::from_qualified_str(task.database_id, qualified)?;
    Ok(state
        .credentials
        .catalog()
        .get_collection(task.database_id, task.tenant_id.as_u64(), key.name())?
        // A document collection declares at most one key column.
        .and_then(|coll| coll.single_declared_key().map(str::to_string)))
}

/// The source surrogate a rewritten document point-read fetches.
/// A point-get answers with the row body alone, no surrogate — deciding
/// suppression from the plan keeps it consistent with scans.
fn point_read_surrogate(plan: &PhysicalPlan) -> Option<u32> {
    match plan {
        PhysicalPlan::Document(DocumentOp::PointGet { surrogate, .. }) => {
            surrogate.map(|s| s.as_u32())
        }
        _ => None,
    }
}
