// SPDX-License-Identifier: BUSL-1.1

//! Sync refusal dispatch: consume the sequence of a frame the session refused.

use nodedb_physical::physical_plan::MetaOp;
use nodedb_types::QualifiedCollection;
use nodedb_types::sync::violation::ViolationType;
use nodedb_types::sync::wire::SyncProvenance;

use crate::bridge::envelope::PhysicalPlan;
use crate::control::state::SharedState;
use crate::event::EventSource;
use crate::types::{DatabaseId, TenantId};

use super::response::dispatch_trusted_internal_sync_response;

/// Propose the `MetaOp::SyncRefuse` of the frame `provenance` names, on the
/// home vShard of `collection`.
///
/// The dispatch is trusted. The session refused the frame because its
/// identity lacks a grant, so the refusal checks none. `tenant_id` and
/// `database_id` are the session's. Returns the core's `SyncAckResult`
/// payload, or its typed gate error.
pub(crate) async fn dispatch_sync_refusal(
    state: &SharedState,
    tenant_id: TenantId,
    database_id: DatabaseId,
    collection: &str,
    provenance: SyncProvenance,
    violation: ViolationType,
) -> crate::Result<Vec<u8>> {
    let plan = PhysicalPlan::Meta(MetaOp::SyncRefuse {
        collection: QualifiedCollection::new(database_id, collection),
        provenance,
        violation,
    });
    let response = dispatch_trusted_internal_sync_response(
        state,
        tenant_id,
        database_id,
        nodedb_types::CollectionKey::from_bare(database_id, collection).vshard(),
        plan,
        EventSource::CrdtSync,
    )
    .await?;
    crate::control::server::shared::response_payload::payload_or_typed_error(response)
}
