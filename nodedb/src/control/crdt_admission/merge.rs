// SPDX-License-Identifier: BUSL-1.1

//! Admit a CRDT document-to-document merge delta generated inside the vShard's
//! admission slot.

use nodedb_physical::physical_plan::CrdtOp;

use super::policy::CrdtPostImagePolicy;
use crate::bridge::envelope::{ErrorCode, PhysicalPlan, Status};
use crate::control::security::audit::ArcAuditEmitter;
use crate::control::security::identity::{AuthenticatedIdentity, Permission};
use crate::control::server::shared::authorization::authorize_collection;
use crate::control::server::shared::ddl::sync_dispatch::{
    SystemReason, SystemTask, dispatch_system_response_with_source,
};
use crate::control::server::shared::session::StatementDeadline;
use crate::control::state::SharedState;
use crate::event::EventSource;
use crate::types::{DatabaseId, TenantId};

use super::fence::{apply_fenced, stamp_fence};
use super::legs::preview;
use super::request::CrdtAdmissionOutcome;
use super::workflow::{CrdtAdmissionWorkflow, FRONTIER_RETRY_LIMIT};

/// Request parameters for [`dispatch_crdt_merge_admitted`].
pub(crate) struct CrdtMergeAdmissionRequest<'a> {
    pub tenant_id: TenantId,
    pub database_id: DatabaseId,
    pub identity: &'a AuthenticatedIdentity,
    /// Bare collection name for RBAC collection authorization and surrogate key derivation.
    pub bare_collection: &'a str,
    /// Database-qualified collection name (`db_qualified(database_id, bare_collection)`).
    pub qualified_collection: &'a str,
    pub source_id: &'a str,
    pub target_id: &'a str,
    pub deadline: StatementDeadline,
    pub event_source: EventSource,
    pub policy: &'a dyn CrdtPostImagePolicy,
}

/// Authorize, read-RLS-gate, generate, preview, and admit a `CRDT MERGE` delta
/// without releasing the vShard admission slot.
///
/// A stale apply fence regenerates the merge delta from authoritative state
/// before retrying so neither the delta nor policy output is reused across
/// concurrent writes.
pub(crate) async fn dispatch_crdt_merge_admitted(
    state: &SharedState,
    request: CrdtMergeAdmissionRequest<'_>,
) -> crate::Result<Option<CrdtAdmissionOutcome>> {
    let CrdtMergeAdmissionRequest {
        tenant_id,
        database_id,
        identity,
        bare_collection,
        qualified_collection,
        source_id,
        target_id,
        deadline,
        event_source,
        policy,
    } = request;

    let audit = ArcAuditEmitter(std::sync::Arc::clone(&state.audit));
    for permission in [Permission::Read, Permission::Write] {
        authorize_collection(
            identity,
            database_id,
            bare_collection,
            permission,
            &state.permissions,
            &state.roles,
            &audit,
        )?;
    }

    if !identity.is_superuser()
        && !state
            .rls
            .read_policies(tenant_id.as_u64(), qualified_collection)
            .is_empty()
    {
        return Err(crate::Error::RejectedAuthz {
            tenant_id,
            resource: format!("RLS read policy denied collection '{qualified_collection}'"),
        });
    }

    let target_surrogate = if source_id != target_id {
        Some(
            crate::control::server::surrogate_exchange::assign_surrogate_routed(
                state,
                nodedb_types::CollectionKey::from_bare(database_id, bare_collection),
                tenant_id,
                target_id.as_bytes(),
                crate::types::TraceId::ZERO,
            )
            .await?,
        )
    } else {
        None
    };

    let _lease = crate::control::server::shared::clone_write::collections_write_lease(
        state,
        tenant_id,
        database_id,
        [qualified_collection.to_owned()],
    )
    .await?;

    let workflow = CrdtAdmissionWorkflow::new(
        state,
        tenant_id,
        database_id,
        qualified_collection,
        deadline,
        event_source,
        policy,
    )?;

    workflow
        .run(|| {
            merge_locked(
                &workflow,
                identity.user_id,
                source_id,
                target_id,
                target_surrogate,
            )
        })
        .await
}

/// Generate, preview, and propose the merge delta inside the vShard slot.
async fn merge_locked(
    workflow: &CrdtAdmissionWorkflow<'_>,
    peer_id: u64,
    source_id: &str,
    target_id: &str,
    target_surrogate: Option<nodedb_types::Surrogate>,
) -> crate::Result<Option<CrdtAdmissionOutcome>> {
    for _attempt in 0..FRONTIER_RETRY_LIMIT {
        let delta = generate_merge_delta(workflow, source_id, target_id).await?;
        if delta.is_empty() {
            return Ok(None);
        }
        let Some(surrogate) = target_surrogate else {
            return Err(crate::Error::Internal {
                detail: "CRDT merge generated a non-empty delta without a target surrogate".into(),
            });
        };

        let plan = PhysicalPlan::Crdt(CrdtOp::Apply {
            collection: nodedb_types::QualifiedCollection::from_stored(
                workflow.database_id,
                workflow.collection.to_owned(),
            )?,
            document_id: target_id.to_owned(),
            delta: delta.clone(),
            peer_id,
            mutation_id: 0,
            surrogate,
            provenance: None,
            constraint_version_required: 0,
            expected_frontier_digest: None,
            // A merge keeps the target row's valid-time interval.
            valid_time: nodedb_physical::physical_plan::ValidTimeChange::default(),
        });

        let preview = preview(workflow, target_id, &delta, false).await?;
        workflow.policy.evaluate(&preview)?;
        match apply_fenced(workflow, stamp_fence(plan, preview.frontier_digest)?).await {
            Err(crate::Error::DataPlane(ErrorCode::CrdtFrontierMismatch { .. })) => {}
            result => return result.map(Some),
        }
    }

    Err(crate::Error::CrdtAdmissionRetriesExhausted {
        vshard_id: workflow.vshard_id,
        attempts: FRONTIER_RETRY_LIMIT,
    })
}

async fn generate_merge_delta(
    workflow: &CrdtAdmissionWorkflow<'_>,
    source_id: &str,
    target_id: &str,
) -> crate::Result<Vec<u8>> {
    let response = dispatch_system_response_with_source(
        workflow.state,
        SystemTask::new(
            SystemReason::AdmittedContinuation,
            workflow.tenant_id,
            nodedb_types::CollectionKey::from_qualified_str(
                workflow.database_id,
                workflow.collection,
            )?,
            PhysicalPlan::Crdt(CrdtOp::BuildMergeDelta {
                collection: nodedb_types::QualifiedCollection::from_stored(
                    workflow.database_id,
                    workflow.collection.to_owned(),
                )?,
                source_id: source_id.to_owned(),
                target_id: target_id.to_owned(),
            }),
        ),
        workflow.deadline,
        workflow.event_source,
    )
    .await
    .map_err(|error| workflow.before_propose(error))?;

    if response.status != Status::Ok {
        return Err(match response.error_code.as_deref() {
            Some(code) => crate::Error::DataPlane(code.clone()),
            None => crate::Error::Internal {
                detail: String::from_utf8_lossy(&response.payload).into_owned(),
            },
        });
    }
    Ok(response.payload.to_vec())
}
