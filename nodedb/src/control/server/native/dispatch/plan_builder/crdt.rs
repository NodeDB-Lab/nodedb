// SPDX-License-Identifier: BUSL-1.1

//! CRDT plan builders.

use nodedb_types::QualifiedCollection;
use nodedb_types::protocol::TextFields;
use sonic_rs;

use crate::bridge::envelope::PhysicalPlan;
use nodedb_physical::physical_plan::CrdtOp;

use super::super::DispatchCtx;
use super::require_doc_id;

pub(crate) async fn build_read(
    ctx: &DispatchCtx<'_>,
    fields: &TextFields,
    collection: &str,
) -> crate::Result<PhysicalPlan> {
    let document_id = require_doc_id(fields)?;
    Ok(PhysicalPlan::Crdt(CrdtOp::Read {
        collection: QualifiedCollection::new(ctx.database_id(), collection),
        document_id,
    }))
}

pub(crate) async fn build_apply(
    ctx: &DispatchCtx<'_>,
    fields: &TextFields,
    collection: &str,
) -> crate::Result<PhysicalPlan> {
    let document_id = require_doc_id(fields)?;
    let delta = bounded_delta(fields)?;
    let peer_id = fields.peer_id.unwrap_or(0);

    // Use provided mutation_id, or generate deterministic one from content hash.
    let mutation_id = fields.mutation_id.unwrap_or_else(|| {
        // Deterministic dedup key from (peer_id, delta).
        let mut combined = peer_id.to_le_bytes().to_vec();
        combined.extend_from_slice(&delta);
        crate::util::fnv1a_hash(&combined)
    });

    let valid_time = apply_valid_time(ctx, collection, fields)?;
    let surrogate =
        super::helpers::assign_surrogate(ctx, collection, document_id.as_bytes()).await?;

    Ok(PhysicalPlan::Crdt(CrdtOp::Apply {
        collection: QualifiedCollection::new(ctx.database_id(), collection),
        document_id,
        delta,
        peer_id,
        mutation_id,
        surrogate,
        provenance: None,
        // Native admission does not yet stamp a constraint fence; `0` leaves
        // the apply-time write-gate open. Catalog-based stamping here is a
        // tracked follow-up (parity with the sync admission path).
        constraint_version_required: 0,
        expected_frontier_digest: None,
        valid_time,
    }))
}

/// The valid-time change a native delta apply into `collection` makes.
///
/// The delta names its interval in the request bounds, never in its rows.
/// The bounds pass the rule a sync delta's envelope passes.
fn apply_valid_time(
    ctx: &DispatchCtx<'_>,
    collection: &str,
    fields: &TextFields,
) -> crate::Result<nodedb_physical::physical_plan::ValidTimeChange> {
    let names_bound = fields.valid_from_ms.is_some() || fields.valid_until_ms.is_some();
    let bitemporal = names_bound
        && ctx
            .state
            .credentials
            .catalog()
            .get_collection(
                ctx.database_id(),
                ctx.identity.tenant_id.as_u64(),
                collection,
            )?
            .is_some_and(|stored| stored.bitemporal);
    Ok(crate::control::crdt_admission::delta_valid_time(
        collection,
        bitemporal,
        fields.valid_from_ms,
        fields.valid_until_ms,
    )?)
}

fn bounded_delta(fields: &TextFields) -> crate::Result<Vec<u8>> {
    let delta = fields
        .delta
        .as_ref()
        .ok_or_else(|| crate::Error::BadRequest {
            detail: "missing 'delta'".to_string(),
        })?;
    if delta.len() > nodedb_crdt::DEFAULT_MAX_DELTA_BYTES {
        return Err(crate::Error::LimitExceeded {
            limit_name: "max_crdt_delta_bytes",
            value: delta.len() as u64,
            max: nodedb_crdt::DEFAULT_MAX_DELTA_BYTES as u64,
        });
    }
    Ok(delta.clone())
}

pub(crate) async fn build_alter_policy(
    ctx: &DispatchCtx<'_>,
    fields: &TextFields,
    collection: &str,
) -> crate::Result<PhysicalPlan> {
    let policy = fields
        .policy
        .as_ref()
        .ok_or_else(|| crate::Error::BadRequest {
            detail: "missing 'policy'".to_string(),
        })?;
    let policy_json = sonic_rs::to_string(policy).map_err(|e| crate::Error::BadRequest {
        detail: format!("invalid policy: {e}"),
    })?;
    Ok(PhysicalPlan::Crdt(CrdtOp::SetPolicy {
        collection: QualifiedCollection::new(ctx.database_id(), collection),
        policy_json,
    }))
}

/// Extract `list_path` from request fields.
fn require_list_path(fields: &TextFields) -> crate::Result<String> {
    fields
        .list_path
        .as_ref()
        .cloned()
        .ok_or_else(|| crate::Error::BadRequest {
            detail: "missing 'list_path'".to_string(),
        })
}

/// Extract a list index field and narrow it to `usize`.
///
/// A missing or out-of-range value is a typed decode error — never a
/// silent default to `0`, since a position-based CRDT op landing at the
/// wrong index is data corruption, not a benign fallback.
fn require_list_index(value: Option<u64>, field_name: &str) -> crate::Result<usize> {
    let raw = value.ok_or_else(|| crate::Error::BadRequest {
        detail: format!("missing '{field_name}'"),
    })?;
    usize::try_from(raw).map_err(|_| crate::Error::BadRequest {
        detail: format!("'{field_name}' value {raw} exceeds platform usize range"),
    })
}

/// The block fields of a `CrdtListInsert`: a `Value::Object`, encoded as
/// the native object body `CrdtOp::ListInsert` carries. A missing or
/// non-object value is refused.
fn require_list_block(fields: &TextFields) -> crate::Result<Vec<u8>> {
    match fields.list_fields.as_ref() {
        Some(nodedb_types::Value::Object(block)) => {
            nodedb_physical::physical_plan::encode_fields_body(block).map_err(|e| {
                crate::Error::BadRequest {
                    detail: e.to_string(),
                }
            })
        }
        Some(other) => Err(crate::Error::BadRequest {
            detail: format!(
                "'list_fields' holds {}, expected an object",
                other.type_name()
            ),
        }),
        None => Err(crate::Error::BadRequest {
            detail: "missing 'list_fields'".to_string(),
        }),
    }
}

pub(crate) async fn build_list_insert(
    ctx: &DispatchCtx<'_>,
    fields: &TextFields,
    collection: &str,
) -> crate::Result<PhysicalPlan> {
    let document_id = require_doc_id(fields)?;
    let list_path = require_list_path(fields)?;
    let index = require_list_index(fields.list_index, "list_index")?;
    let block = require_list_block(fields)?;

    let surrogate =
        super::helpers::assign_surrogate(ctx, collection, document_id.as_bytes()).await?;

    Ok(PhysicalPlan::Crdt(CrdtOp::ListInsert {
        collection: QualifiedCollection::new(ctx.database_id(), collection),
        document_id,
        list_path,
        index,
        fields: block,
        surrogate,
    }))
}

pub(crate) async fn build_list_delete(
    ctx: &DispatchCtx<'_>,
    fields: &TextFields,
    collection: &str,
) -> crate::Result<PhysicalPlan> {
    let document_id = require_doc_id(fields)?;
    let list_path = require_list_path(fields)?;
    let index = require_list_index(fields.list_index, "list_index")?;

    let surrogate =
        super::helpers::assign_surrogate(ctx, collection, document_id.as_bytes()).await?;

    Ok(PhysicalPlan::Crdt(CrdtOp::ListDelete {
        collection: QualifiedCollection::new(ctx.database_id(), collection),
        document_id,
        list_path,
        index,
        surrogate,
    }))
}

pub(crate) async fn build_list_move(
    ctx: &DispatchCtx<'_>,
    fields: &TextFields,
    collection: &str,
) -> crate::Result<PhysicalPlan> {
    let document_id = require_doc_id(fields)?;
    let list_path = require_list_path(fields)?;
    let from_index = require_list_index(fields.list_from_index, "list_from_index")?;
    let to_index = require_list_index(fields.list_to_index, "list_to_index")?;

    let surrogate =
        super::helpers::assign_surrogate(ctx, collection, document_id.as_bytes()).await?;

    Ok(PhysicalPlan::Crdt(CrdtOp::ListMove {
        collection: QualifiedCollection::new(ctx.database_id(), collection),
        document_id,
        list_path,
        from_index,
        to_index,
        surrogate,
    }))
}

#[cfg(test)]
#[path = "crdt_tests.rs"]
mod tests;
