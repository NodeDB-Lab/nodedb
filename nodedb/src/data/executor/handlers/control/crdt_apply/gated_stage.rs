// SPDX-License-Identifier: BUSL-1.1

//! Stage-and-export helper for the sync-gated CRDT apply path.

use nodedb_types::Surrogate;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::control::crdt_materialize::MergedRow;
use crate::engine::crdt::tenant_state::{
    ApplyTarget, DeltaSigningAdmission, StagedInstall, TenantCrdtEngine, ValidatedApplyOutcome,
};

use super::disposition::GateOutcome;

/// Inputs for applying and staging one sync-gated delta against an open engine.
pub(super) struct StagedSyncDelta<'a> {
    pub collection: &'a str,
    pub document_id: &'a str,
    pub delta: &'a [u8],
    pub surrogate: Surrogate,
    pub peer_id: u64,
    pub constraint_version_required: u64,
    pub tenant_id: u64,
    pub auth_user_id: u64,
    pub auth_device_id: u64,
    pub auth_seq_no: u64,
    pub delta_signature: [u8; 32],
    pub signing_required: bool,
}

/// Result of running [`apply_and_stage_sync_delta`] on a live `TenantCrdtEngine`.
pub(super) struct StagedSyncResult {
    pub outcome: GateOutcome,
    pub materialized: crate::Result<Option<MergedRow>>,
    pub declared_row_present: bool,
    pub staged: Option<StagedInstall>,
    pub crdt_bytes: Vec<u8>,
}

/// Apply one sync-gated delta into a staged candidate and, when it advances
/// the document, encode the merged row and export the compact Loro update bytes.
pub(super) fn apply_and_stage_sync_delta(
    engine: &mut TenantCrdtEngine,
    input: StagedSyncDelta<'_>,
    crs: &nodedb_crs::CrsContext<'_>,
) -> StagedSyncResult {
    let installed = engine.installed_constraint_version(input.collection);
    if input.constraint_version_required > installed {
        return StagedSyncResult {
            outcome: GateOutcome::Pending { installed },
            materialized: Ok(None),
            declared_row_present: false,
            staged: None,
            crdt_bytes: Vec::new(),
        };
    }

    let before_vv = engine.oplog_vv(input.collection);
    // Staged: the state this apply displaces is kept until the merged row has
    // landed in the sparse store, so a projection that fails can put it back
    // and the CRDT state never runs ahead of its projection.
    let (applied, staged) = engine.apply_committed_delta_staged(
        input.collection,
        input.delta,
        ApplyTarget::Document {
            document_id: input.document_id,
            surrogate: input.surrogate,
        },
        input.peer_id,
        DeltaSigningAdmission {
            auth: nodedb_crdt::CrdtAuthContext {
                user_id: input.auth_user_id,
                tenant_id: input.tenant_id,
                auth_expires_at: 0,
                delta_signature: input.delta_signature,
                device_id: input.auth_device_id,
                seq_no: input.auth_seq_no,
            },
            required: input.signing_required,
            preverified: true,
        },
        crs,
    );
    // On a Clean apply that actually imported something, read the merged row
    // back and encode it while the engine borrow is still live so the bytes can
    // be materialized into the sparse store.
    let advanced = matches!(
        applied,
        ValidatedApplyOutcome::Clean {
            imported_ops: 1..,
            ..
        }
    );
    let (materialized, crdt_bytes) = if advanced {
        let bytes = engine.export_updates_from_bounded(
            input.collection,
            before_vv.as_ref(),
            nodedb_crdt::state::DEFAULT_MAX_DELTA_BYTES,
        );
        (
            CoreLoop::encode_merged_row(engine, input.collection, input.document_id).map(Some),
            bytes,
        )
    } else {
        (Ok(None), Vec::new())
    };
    let declared_row_present = engine.row_exists(input.collection, input.document_id);
    StagedSyncResult {
        outcome: GateOutcome::Applied(applied),
        materialized,
        declared_row_present,
        staged,
        crdt_bytes,
    }
}
