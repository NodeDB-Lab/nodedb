// SPDX-License-Identifier: BUSL-1.1

//! Native point writes into a CRDT document collection.
//!
//! A CRDT collection's rows live in its Loro document. The sparse store holds
//! their projection. A native put or delete lowers to the CRDT row write a
//! SQL statement lowers to. A plain document write lands in the projection
//! alone, so the Loro document, sync and later merges never see it.
//!
//! The row's valid time rides on the op beside its fields. The fields never
//! hold `_ts_valid_from` / `_ts_valid_until`.

use nodedb_physical::physical_plan::{CrdtOp, CrdtWriteVerb, ValidTimeChange, encode_fields_body};
use nodedb_types::{QualifiedCollection, Surrogate, Value};

use super::super::DispatchCtx;
use super::document_identity::{identified_body, identity_column};
use crate::bridge::envelope::PhysicalPlan;

/// Whether the catalog holds `collection` as a CRDT collection.
pub(super) fn collection_is_crdt(ctx: &DispatchCtx<'_>, collection: &str) -> crate::Result<bool> {
    Ok(ctx
        .state
        .credentials
        .catalog()
        .get_collection(
            ctx.database_id(),
            ctx.identity.tenant_id.as_u64(),
            collection,
        )?
        .is_some_and(|stored| stored.crdt))
}

/// Refuse the set-level native write `write` into the CRDT collection
/// `collection`. A CRDT row write targets one key. A set-level document op
/// lands in the projection alone, as a SQL predicate write would.
pub(super) fn refuse_crdt_set_write(
    ctx: &DispatchCtx<'_>,
    collection: &str,
    write: &str,
) -> crate::Result<()> {
    if !collection_is_crdt(ctx, collection)? {
        return Ok(());
    }
    Err(crate::Error::BadRequest {
        detail: format!(
            "{write} on CRDT collection '{collection}' is not supported. Target rows by \
             primary key with a point put or delete."
        ),
    })
}

/// One native put into a CRDT collection.
pub(super) struct CrdtPut<'a> {
    pub collection: &'a str,
    pub document_id: String,
    /// The body the client sent: a native object, a MessagePack map or
    /// JSON object text.
    pub body: &'a [u8],
    /// The collection's declared primary key, `None` for the default `id`.
    pub declared_primary_key: Option<String>,
    pub surrogate: Surrogate,
    pub valid_time: ValidTimeChange,
}

/// The full-replace CRDT row write of a native put. The fields name the
/// document id under the identity column, as a SQL INSERT row does.
pub(super) fn crdt_put_plan(
    ctx: &DispatchCtx<'_>,
    put: CrdtPut<'_>,
) -> crate::Result<PhysicalPlan> {
    let CrdtPut {
        collection,
        document_id,
        body,
        declared_primary_key,
        surrogate,
        valid_time,
    } = put;
    let column = identity_column(declared_primary_key);
    let identified = identified_body(body, &document_id, &column)?;
    let Value::Object(fields) =
        nodedb_types::object_msgpack::decode_object(&identified).map_err(|e| {
            crate::Error::BadRequest {
                detail: format!("document '{document_id}': body does not decode: {e}"),
            }
        })?
    else {
        return Err(crate::Error::BadRequest {
            detail: format!("document '{document_id}': body is not an object"),
        });
    };
    let fields = encode_fields_body(&fields).map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("document '{document_id}': crdt fields body: {e}"),
    })?;
    Ok(PhysicalPlan::Crdt(CrdtOp::DocUpsert {
        collection: QualifiedCollection::new(ctx.database_id(), collection),
        document_id,
        fields,
        surrogate,
        partial: false,
        verb: CrdtWriteVerb::Upsert,
        valid_time,
        // The native protocol has no RETURNING clause.
        returning: None,
        rls_filters: Vec::new(),
    }))
}

/// The CRDT truncate of a native truncate. Every row leaves the Loro
/// document and its projection, as a SQL `TRUNCATE` removes it.
pub(super) fn crdt_truncate_plan(
    ctx: &DispatchCtx<'_>,
    collection: &str,
    declared_primary_key: Option<String>,
) -> PhysicalPlan {
    PhysicalPlan::Crdt(CrdtOp::DocTruncate {
        collection: QualifiedCollection::new(ctx.database_id(), collection),
        // The native protocol has no RESTART IDENTITY clause.
        restart_identity: false,
        declared_primary_key,
    })
}

/// The CRDT row delete of a native delete. `None` when the key is unbound:
/// no row matches.
pub(super) fn crdt_delete_plan(
    ctx: &DispatchCtx<'_>,
    collection: &str,
    document_id: String,
    surrogate: Option<Surrogate>,
) -> PhysicalPlan {
    PhysicalPlan::Crdt(CrdtOp::DocDelete {
        collection: QualifiedCollection::new(ctx.database_id(), collection),
        document_id,
        surrogate,
        // The native protocol has no RETURNING clause.
        returning: None,
        rls_filters: Vec::new(),
    })
}
