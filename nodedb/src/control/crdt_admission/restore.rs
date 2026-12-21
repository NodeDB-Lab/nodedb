// SPDX-License-Identifier: BUSL-1.1

//! Admit a restore delta generated inside the vShard's admission slot.

use nodedb_physical::physical_plan::CrdtOp;

use crate::bridge::envelope::{ErrorCode, PhysicalPlan};
use crate::control::state::SharedState;

use super::fence::{apply_fenced, stamp_fence};
use super::legs::{generate_restore_delta, preview};
use super::request::{CrdtAdmissionOutcome, CrdtRestoreAdmissionRequest};
use super::workflow::{CrdtAdmissionWorkflow, FRONTIER_RETRY_LIMIT};

/// Generate a restore delta and admit it without releasing the vShard slot.
/// A stale apply fence regenerates the delta from authoritative state before
/// retrying, so neither historical projection nor policy output is reused.
pub(crate) async fn dispatch_crdt_restore_admitted(
    state: &SharedState,
    request: CrdtRestoreAdmissionRequest<'_>,
) -> crate::Result<Option<CrdtAdmissionOutcome>> {
    let CrdtRestoreAdmissionRequest {
        tenant_id,
        database_id,
        collection,
        document_id,
        target_version_json,
        surrogate,
        peer_id,
        deadline,
        event_source,
        policy,
    } = request;
    // The restore writes a delta like any apply; the lease gates it on a
    // drained collection and lives until its outcome.
    let _lease = crate::control::server::shared::clone_write::collections_write_lease(
        state,
        tenant_id,
        database_id,
        [collection.to_owned()],
    )
    .await?;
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
        .run(|| {
            restore_locked(
                &workflow,
                document_id,
                target_version_json,
                surrogate,
                peer_id,
            )
        })
        .await
}

/// Generate, preview and propose the restore delta, inside the slot.
async fn restore_locked(
    workflow: &CrdtAdmissionWorkflow<'_>,
    document_id: &str,
    target_version_json: &str,
    surrogate: nodedb_types::Surrogate,
    peer_id: u64,
) -> crate::Result<Option<CrdtAdmissionOutcome>> {
    for _attempt in 0..FRONTIER_RETRY_LIMIT {
        let delta =
            generate_restore_delta(workflow, document_id, target_version_json, surrogate).await?;
        if delta.is_empty() {
            return Ok(None);
        }
        let plan = PhysicalPlan::Crdt(CrdtOp::Apply {
            collection: nodedb_types::QualifiedCollection::from_stored(
                workflow.database_id,
                workflow.collection.to_owned(),
            )?,
            document_id: document_id.to_owned(),
            delta: delta.clone(),
            peer_id,
            mutation_id: 0,
            surrogate,
            provenance: None,
            constraint_version_required: 0,
            expected_frontier_digest: None,
            // A restore forward-mutates the row and keeps its stored interval.
            valid_time: nodedb_physical::physical_plan::ValidTimeChange::default(),
        });
        let preview = preview(workflow, document_id, &delta, false).await?;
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

#[cfg(test)]
#[path = "restore_tests.rs"]
mod tests;
