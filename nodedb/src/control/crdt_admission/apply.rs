// SPDX-License-Identifier: BUSL-1.1

//! Preview, authorize, fence, and durably apply one CRDT delta.

use nodedb_physical::physical_plan::CrdtOp;

use crate::bridge::envelope::{ErrorCode, PhysicalPlan};
use crate::control::server::shared::authorization::AuthorizedTask;
use crate::control::state::SharedState;

use super::fence::{apply_fenced, stamp_fence};
use super::legs::preview;
use super::request::{
    AuthorizedCrdtApplyAdmissionRequest, CrdtAdmissionOutcome, CrdtApplyAdmissionRequest,
};
use super::workflow::{CrdtAdmissionWorkflow, FRONTIER_RETRY_LIMIT};

/// Preview, authorize, fence, and durably apply one externally authorized delta.
pub async fn dispatch_authorized_crdt_apply_admitted_outcome(
    state: &SharedState,
    request: AuthorizedCrdtApplyAdmissionRequest<'_>,
) -> crate::Result<CrdtAdmissionOutcome> {
    let AuthorizedCrdtApplyAdmissionRequest {
        authorized,
        collection,
        deadline,
        event_source,
        policy,
    } = request;
    enforce_external_signing_policy(state, &authorized, collection)?;
    let task = authorized.into_physical_task();
    dispatch_crdt_apply_admitted_outcome(
        state,
        CrdtApplyAdmissionRequest {
            tenant_id: task.tenant_id,
            database_id: task.database_id,
            collection,
            plan: task.plan,
            deadline,
            event_source,
            policy,
        },
    )
    .await
}

/// `collection` is db-qualified. The catalog keys collections by the bare
/// name, so the lookup de-qualifies it first.
fn enforce_external_signing_policy(
    state: &SharedState,
    authorized: &AuthorizedTask,
    collection: &str,
) -> crate::Result<()> {
    let bare =
        nodedb_types::CollectionKey::from_qualified_str(authorized.database_id(), collection)?
            .name();
    let stored = state
        .credentials
        .catalog()
        .get_collection(
            authorized.database_id(),
            authorized.tenant_id().as_u64(),
            bare,
        )?
        .ok_or_else(|| crate::Error::CollectionNotFound {
            tenant_id: authorized.tenant_id(),
            collection: bare.to_owned(),
        })?;
    if stored.crdt_signing_required
        && matches!(authorized.plan(), PhysicalPlan::Crdt(CrdtOp::Apply { .. }))
    {
        return Err(crate::Error::RejectedAuthz {
            tenant_id: authorized.tenant_id(),
            resource: format!("collection:{bare}:unsigned_crdt_delta_requires_authenticated_sync"),
        });
    }
    Ok(())
}

/// Preview, authorize, fence, and durably apply one trusted-internal CRDT delta.
pub(crate) async fn dispatch_crdt_apply_admitted_outcome(
    state: &SharedState,
    request: CrdtApplyAdmissionRequest<'_>,
) -> crate::Result<CrdtAdmissionOutcome> {
    let CrdtApplyAdmissionRequest {
        tenant_id,
        database_id,
        collection,
        plan,
        deadline,
        event_source,
        policy,
    } = request;
    // Every CRDT apply converges here; the lease gates it on a drained
    // collection and lives until the apply's outcome.
    let _lease = crate::control::server::shared::clone_write::write_lease(
        state,
        tenant_id,
        database_id,
        &plan,
    )
    .await?;
    let (document_id, delta, interval_only) = match &plan {
        PhysicalPlan::Crdt(CrdtOp::Apply {
            collection: plan_collection,
            document_id,
            delta,
            expected_frontier_digest: None,
            ..
        }) if plan_collection.as_str() == collection => (document_id.clone(), delta.clone(), false),
        PhysicalPlan::Crdt(CrdtOp::ApplyAuthenticated {
            collection: plan_collection,
            document_id,
            delta,
            expected_frontier_digest: None,
            interval_only,
            ..
        }) if plan_collection.as_str() == collection => {
            (document_id.clone(), delta.clone(), *interval_only)
        }
        PhysicalPlan::Crdt(
            CrdtOp::Apply {
                expected_frontier_digest: Some(_),
                ..
            }
            | CrdtOp::ApplyAuthenticated {
                expected_frontier_digest: Some(_),
                ..
            },
        ) => return Err(crate::Error::CrdtAdmissionCallerFence),
        _ => {
            return Err(crate::Error::CrdtAdmissionInvalidPlan {
                reason: "expected an unfenced CRDT Apply for the supplied collection",
            });
        }
    };
    let workflow = CrdtAdmissionWorkflow::new(
        state,
        tenant_id,
        database_id,
        collection,
        deadline,
        event_source,
        policy,
    )?;
    workflow
        .run(|| admit_apply_locked(&workflow, plan, &document_id, &delta, interval_only))
        .await
}

async fn admit_apply_locked(
    workflow: &CrdtAdmissionWorkflow<'_>,
    plan: PhysicalPlan,
    document_id: &str,
    delta: &[u8],
    interval_only: bool,
) -> crate::Result<CrdtAdmissionOutcome> {
    for _attempt in 0..FRONTIER_RETRY_LIMIT {
        let preview = preview(workflow, document_id, delta, interval_only).await?;
        workflow.policy.evaluate(&preview)?;
        let fenced = stamp_fence(plan.clone(), preview.frontier_digest)?;
        match apply_fenced(workflow, fenced).await {
            Err(crate::Error::DataPlane(ErrorCode::CrdtFrontierMismatch { .. })) => {}
            // The trim count belongs to the preview that fenced *this* attempt.
            // A retry re-previews against the advanced frontier and produces its
            // own count, so the two are never mixed.
            result => {
                return result.map(|outcome| outcome.with_trimmed_ops(preview.trimmed_ops));
            }
        }
    }
    Err(crate::Error::CrdtAdmissionRetriesExhausted {
        vshard_id: workflow.vshard_id,
        attempts: FRONTIER_RETRY_LIMIT,
    })
}

/// Payload-only wrapper for an externally authorized caller.
pub async fn dispatch_authorized_crdt_apply_admitted(
    state: &SharedState,
    request: AuthorizedCrdtApplyAdmissionRequest<'_>,
) -> crate::Result<Vec<u8>> {
    Ok(
        dispatch_authorized_crdt_apply_admitted_outcome(state, request)
            .await?
            .payload,
    )
}

#[cfg(test)]
#[path = "apply_tests.rs"]
mod tests;
