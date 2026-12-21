// SPDX-License-Identifier: BUSL-1.1

//! Decode a resolved document write record into
//! `DocumentOp::ResolvedWrite`. Every mutation travels on the record,
//! surrogate and valid interval included.

use super::document::plan_targets;
use crate::bridge::envelope::PhysicalPlan;
use crate::types::DatabaseId;
use nodedb_physical::physical_plan::DocumentOp;
use nodedb_types::QualifiedCollection;

/// Reconstruct a resolved document write plan (`DocumentOp::ResolvedWrite`).
pub(super) fn resolved_write(
    database_id: DatabaseId,
    mutations: &[super::super::types::DocumentResolvedMutationWire],
    response_payload: &[u8],
) -> crate::Result<PhysicalPlan> {
    use super::super::types::DocumentResolvedMutationWire as W;
    use nodedb_physical::physical_plan::DocumentResolvedMutation as M;

    let decoded = mutations
        .iter()
        .map(|m| match m {
            W::Put {
                collection,
                document_id,
                surrogate,
                value,
                precondition,
                precondition_valid_time,
                resolved_sum_targets,
                valid_time,
            } => Ok(M::Put {
                surrogate: nodedb_types::Surrogate::new(*surrogate),
                collection: QualifiedCollection::from_stored(database_id, collection.clone())?,
                document_id: document_id.clone(),
                pk_bytes: document_id.as_bytes().to_vec(),
                value: value.clone(),
                precondition: precondition.clone(),
                precondition_valid_time: *precondition_valid_time,
                resolved_sum_targets: plan_targets(resolved_sum_targets),
                valid_time: *valid_time,
            }),
            W::Delete {
                collection,
                document_id,
                surrogate,
                precondition,
                precondition_valid_time,
                resolved_sum_targets,
            } => Ok(M::Delete {
                surrogate: nodedb_types::Surrogate::new(*surrogate),
                collection: QualifiedCollection::from_stored(database_id, collection.clone())?,
                document_id: document_id.clone(),
                pk_bytes: document_id.as_bytes().to_vec(),
                precondition: precondition.clone(),
                precondition_valid_time: *precondition_valid_time,
                resolved_sum_targets: plan_targets(resolved_sum_targets),
            }),
        })
        .collect::<crate::Result<Vec<_>>>()?;

    Ok(PhysicalPlan::Document(DocumentOp::ResolvedWrite {
        mutations: decoded,
        response_payload: response_payload.to_vec(),
        // Decided before this entry was proposed; the record proves it.
        rls_write_check: nodedb_types::RlsWriteCheck::decided_earlier_in_request(),
    }))
}
