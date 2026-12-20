// SPDX-License-Identifier: BUSL-1.1

//! Document engine plan builders.

use crate::bridge::scan_filter::{FilterOp, ScanFilter};
use nodedb_types::columnar::ColumnarProfile;
use nodedb_types::protocol::TextFields;
use nodedb_types::{CollectionType, QualifiedCollection, Value};

use crate::bridge::envelope::PhysicalPlan;
use nodedb_physical::physical_plan::{
    CrdtOp, CrdtWriteVerb, DocumentOp, KvOp, TimeseriesOp, UpdateValue, ValidTimeBounds,
    ValidTimeChange, encode_fields_body,
};

use super::super::DispatchCtx;
use super::document_crdt::{
    CrdtPut, collection_is_crdt, crdt_delete_plan, crdt_put_plan, refuse_crdt_set_write,
};
use super::document_identity::BodyIdentity;
use super::document_valid_time::{
    KV_PUT, TIMESERIES_PUT, document_put_valid_time, refuse_put_bounds,
};
use super::{collection_type, declared_primary_key, require_doc_id};

fn bad_req(detail: impl Into<String>) -> crate::Error {
    crate::Error::BadRequest {
        detail: detail.into(),
    }
}

fn msgpack_err(detail: String) -> crate::Error {
    crate::Error::Serialization {
        format: "msgpack".into(),
        detail,
    }
}

pub(crate) async fn build_point_get(
    ctx: &DispatchCtx<'_>,
    fields: &TextFields,
    collection: &str,
) -> crate::Result<PhysicalPlan> {
    build_point_get_inner(ctx, fields, collection, false).await
}

pub(crate) async fn build_point_get_versioned(
    ctx: &DispatchCtx<'_>,
    fields: &TextFields,
    collection: &str,
) -> crate::Result<PhysicalPlan> {
    build_point_get_inner(ctx, fields, collection, true).await
}

pub(crate) async fn build_point_get_as_of(
    ctx: &DispatchCtx<'_>,
    fields: &TextFields,
    collection: &str,
) -> crate::Result<PhysicalPlan> {
    let doc_id = require_doc_id(fields)?;
    let as_of_ms = fields.as_of_ms;
    let valid_at_ms = fields.valid_at_ms;
    let system_time = match as_of_ms {
        Some(ms) => nodedb_types::SystemTimeScope::AsOf(ms),
        None => nodedb_types::SystemTimeScope::Current,
    };
    let catalog = ctx.state.credentials.catalog();
    let Some(stored) = catalog.get_collection(
        ctx.database_id(),
        ctx.identity.tenant_id.as_u64(),
        collection,
    )?
    else {
        return Err(crate::Error::CollectionNotFound {
            tenant_id: ctx.identity.tenant_id,
            collection: collection.to_string(),
        });
    };
    if (as_of_ms.is_some() || valid_at_ms.is_some()) && !stored.bitemporal {
        return Err(bad_req(format!(
            "collection '{collection}' is not bitemporal; AS OF / valid-time reads require WITH (bitemporal=true)"
        )));
    }
    match &stored.collection_type {
        CollectionType::KeyValue(_) => Err(bad_req(
            "PointGetAsOf is not supported on key-value collections",
        )),
        CollectionType::Columnar(ColumnarProfile::Timeseries { .. }) => Err(bad_req(
            "PointGetAsOf not supported on timeseries collections (use SQL SELECT with time range)",
        )),
        CollectionType::Columnar(_) => Err(bad_req(
            "PointGetAsOf not supported on columnar collections (use SQL SELECT with filters)",
        )),
        CollectionType::Document(_) => {
            let pk_bytes = doc_id.as_bytes().to_vec();
            let surrogate = super::helpers::existing_surrogate(ctx, collection, &pk_bytes).await?;
            Ok(PhysicalPlan::Document(DocumentOp::PointGet {
                collection: QualifiedCollection::new(ctx.database_id(), collection),
                document_id: doc_id,
                surrogate,
                pk_bytes,
                rls_filters: Vec::new(),
                system_time,
                valid_at_ms,
                include_version: false,
            }))
        }
    }
}

async fn build_point_get_inner(
    ctx: &DispatchCtx<'_>,
    fields: &TextFields,
    collection: &str,
    include_version: bool,
) -> crate::Result<PhysicalPlan> {
    let doc_id = require_doc_id(fields)?;
    match collection_type(ctx, collection)? {
        Some(CollectionType::KeyValue(_)) => {
            if include_version {
                return Err(bad_req(
                    "PointGetVersioned is only supported on document collections",
                ));
            }
            Ok(PhysicalPlan::Kv(KvOp::Get {
                collection: QualifiedCollection::new(ctx.database_id(), collection),
                key: doc_id.into_bytes(),
                rls_filters: Vec::new(),
                surrogate_ceiling: None,
                system_time: nodedb_types::SystemTimeScope::Current,
            }))
        }
        Some(CollectionType::Columnar(ColumnarProfile::Timeseries { .. })) => Err(bad_req(
            "PointGet not supported on timeseries collections (use SQL SELECT with time range)",
        )),
        Some(CollectionType::Columnar(_)) => Err(bad_req(
            "PointGet not supported on columnar collections (use SQL SELECT with filters)",
        )),
        Some(CollectionType::Document(_)) | None => {
            if include_version && collection_is_crdt(ctx, collection)? {
                return Err(bad_req(
                    "PointGetVersioned is not supported on CRDT collections",
                ));
            }
            let pk_bytes = doc_id.as_bytes().to_vec();
            let surrogate = super::helpers::existing_surrogate(ctx, collection, &pk_bytes).await?;
            Ok(PhysicalPlan::Document(DocumentOp::PointGet {
                collection: QualifiedCollection::new(ctx.database_id(), collection),
                document_id: doc_id,
                surrogate,
                pk_bytes,
                rls_filters: Vec::new(),
                system_time: nodedb_types::SystemTimeScope::Current,
                valid_at_ms: None,
                include_version,
            }))
        }
    }
}

pub(crate) async fn build_point_put(
    ctx: &DispatchCtx<'_>,
    fields: &TextFields,
    collection: &str,
) -> crate::Result<PhysicalPlan> {
    if fields.expected_version.is_some() {
        return Err(bad_req(
            "use OpCode::PointPutIfVersion when specifying expected_version",
        ));
    }
    let doc_id = require_doc_id(fields)?;
    let raw_data = fields.data.as_deref().unwrap_or_default();
    let coll_type = collection_type(ctx, collection)?;
    let declared_key = declared_primary_key(ctx, collection)?;
    match coll_type {
        Some(CollectionType::KeyValue(_)) => {
            refuse_put_bounds(collection, KV_PUT, fields)?;
            let key = doc_id.into_bytes();
            let surrogate = super::helpers::assign_surrogate(ctx, collection, &key).await?;
            Ok(PhysicalPlan::Kv(KvOp::Put {
                collection: QualifiedCollection::new(ctx.database_id(), collection),
                // Resolved from the catalog before the write is journaled.
                declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::pending(),
                key,
                value: raw_data.to_vec(),
                ttl_ms: 0,
                surrogate,
                rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
                returning: None,
                rls_filters: Vec::new(),
                provenance: None,
            }))
        }
        Some(CollectionType::Columnar(ColumnarProfile::Timeseries { .. })) => {
            refuse_put_bounds(collection, TIMESERIES_PUT, fields)?;
            let json_str = String::from_utf8_lossy(raw_data);
            let ilp_line = format!("{collection} value={json_str}\n");
            // The line's own surrogate keys its staged row, so a read later in
            // the same transaction observes it.
            let (surrogate, _identity) = ctx
                .state
                .surrogate_assigner
                .assign_fresh(
                    nodedb_types::CollectionKey::from_bare(ctx.database_id(), collection),
                    ctx.tenant_id(),
                )
                .await?;
            Ok(PhysicalPlan::Timeseries(TimeseriesOp::Ingest {
                collection: QualifiedCollection::new(ctx.database_id(), collection),
                payload: ilp_line.into_bytes(),
                format: "ilp".to_string(),
                wal_lsn: None,
                surrogates: vec![surrogate],
                provenance: None,
                rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
                returning: None,
                rls_filters: Vec::new(),
            }))
        }
        Some(CollectionType::Columnar(_)) => Err(bad_req(
            "PointPut not supported on columnar collections (use SQL INSERT)",
        )),
        Some(CollectionType::Document(_)) | None => {
            super::generated_gate::refuse_generated_body(ctx, collection, raw_data)?;
            let valid_time = document_put_valid_time(ctx, collection, fields, raw_data)?;
            if collection_is_crdt(ctx, collection)? {
                return crdt_put(ctx, collection, doc_id, raw_data, declared_key, valid_time).await;
            }
            // The stored body names the document id under its identity
            // column, so the row's stored identity is the id this put keys.
            let value = BodyIdentity::of(coll_type.as_ref(), declared_key)
                .apply(collection, raw_data, &doc_id)?;
            let pk_bytes = doc_id.as_bytes().to_vec();
            let surrogate = super::helpers::assign_surrogate(ctx, collection, &pk_bytes).await?;
            Ok(PhysicalPlan::Document(DocumentOp::PointPut {
                collection: QualifiedCollection::new(ctx.database_id(), collection),
                document_id: doc_id,
                value,
                surrogate,
                pk_bytes,
                // The native protocol has no RETURNING clause, so this
                // write projects nothing and needs no read gate.
                returning: None,
                rls_filters: Vec::new(),
                resolved_sum_targets: Vec::new(),
                rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
                valid_time,
                expected_version: None,
            }))
        }
    }
}

pub(crate) async fn build_point_put_if_version(
    ctx: &DispatchCtx<'_>,
    fields: &TextFields,
    collection: &str,
) -> crate::Result<PhysicalPlan> {
    let expected_version = fields
        .expected_version
        .ok_or_else(|| bad_req("missing 'expected_version' field for PointPutIfVersion"))?;
    let doc_id = require_doc_id(fields)?;
    let raw_data = fields.data.as_deref().unwrap_or_default();
    let coll_type = collection_type(ctx, collection)?;
    let declared_key = declared_primary_key(ctx, collection)?;
    match coll_type {
        Some(CollectionType::KeyValue(_)) => Err(bad_req(
            "PointPutIfVersion is only supported on document collections (use KvCas for KV)",
        )),
        Some(CollectionType::Columnar(_)) => Err(bad_req(
            "PointPutIfVersion is not supported on columnar/timeseries collections",
        )),
        Some(CollectionType::Document(_)) | None => {
            super::generated_gate::refuse_generated_body(ctx, collection, raw_data)?;
            let valid_time = document_put_valid_time(ctx, collection, fields, raw_data)?;
            if collection_is_crdt(ctx, collection)? {
                return Err(bad_req(
                    "PointPutIfVersion is not supported on CRDT collections",
                ));
            }
            let value = BodyIdentity::of(coll_type.as_ref(), declared_key)
                .apply(collection, raw_data, &doc_id)?;
            let pk_bytes = doc_id.as_bytes().to_vec();
            let surrogate = super::helpers::assign_surrogate(ctx, collection, &pk_bytes).await?;
            Ok(PhysicalPlan::Document(DocumentOp::PointPut {
                collection: QualifiedCollection::new(ctx.database_id(), collection),
                document_id: doc_id,
                value,
                surrogate,
                pk_bytes,
                returning: None,
                rls_filters: Vec::new(),
                resolved_sum_targets: Vec::new(),
                rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
                valid_time,
                expected_version: Some(expected_version),
            }))
        }
    }
}

pub(crate) async fn build_point_delete(
    ctx: &DispatchCtx<'_>,
    fields: &TextFields,
    collection: &str,
) -> crate::Result<PhysicalPlan> {
    let doc_id = require_doc_id(fields)?;
    match collection_type(ctx, collection)? {
        Some(CollectionType::KeyValue(_)) => Ok(PhysicalPlan::Kv(KvOp::Delete {
            collection: QualifiedCollection::new(ctx.database_id(), collection),
            keys: vec![doc_id.into_bytes()],
            // Filled by the RLS injection pass this dispatch path runs.
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
            // The native point-delete carries no RETURNING clause.
            returning: None,
            rls_filters: Vec::new(),
            provenance: None,
        })),
        Some(CollectionType::Columnar(ColumnarProfile::Timeseries { .. })) => Err(bad_req(
            "PointDelete not supported on timeseries collections \
             (append-only; use retention policies)",
        )),
        Some(CollectionType::Columnar(_)) => Err(bad_req(
            "PointDelete not supported on columnar collections (append-only)",
        )),
        Some(CollectionType::Document(_)) | None => {
            // A row of an edge-bearing collection is also a graph node. Its
            // delete is a `BulkDelete` on its key, so the edge reconnaissance
            // gate commits the node's edge tombstones with it. A CRDT row
            // takes the CRDT delete first, as a SQL DELETE does.
            let crdt = collection_is_crdt(ctx, collection)?;
            if !crdt && super::helpers::collection_is_edge_bearing(ctx, collection)? {
                return edge_bearing_key_delete(ctx, collection, doc_id);
            }
            let pk_bytes = doc_id.as_bytes().to_vec();
            let surrogate = super::helpers::existing_surrogate(ctx, collection, &pk_bytes).await?;
            // A CRDT row is tombstoned in its Loro document, as a SQL
            // DELETE does.
            if crdt {
                return Ok(crdt_delete_plan(ctx, collection, doc_id, surrogate));
            }
            Ok(PhysicalPlan::Document(DocumentOp::PointDelete {
                collection: QualifiedCollection::new(ctx.database_id(), collection),
                document_id: doc_id,
                surrogate,
                pk_bytes,
                returning: None,
                rls_filters: Vec::new(),
                rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
                resolved_sum_targets: Vec::new(),
            }))
        }
    }
}

/// A `BulkDelete` of the one row whose identity column holds `doc_id`: the
/// declared primary key column, else `id`.
fn edge_bearing_key_delete(
    ctx: &DispatchCtx<'_>,
    collection: &str,
    doc_id: String,
) -> crate::Result<PhysicalPlan> {
    let declared_primary_key = declared_primary_key(ctx, collection)?;
    let filter = ScanFilter {
        field: declared_primary_key
            .clone()
            .unwrap_or_else(|| nodedb_types::DEFAULT_IDENTITY_COLUMN.to_string()),
        op: FilterOp::Eq,
        value: Value::String(doc_id),
        clauses: Vec::new(),
        expr: None,
    };
    let key_filters: Vec<ScanFilter> = std::iter::once(filter).collect();
    let filters = zerompk::to_msgpack_vec(&key_filters)
        .map_err(|e| msgpack_err(format!("key delete filter encode: {e}")))?;
    Ok(PhysicalPlan::Document(DocumentOp::BulkDelete {
        collection: QualifiedCollection::new(ctx.database_id(), collection),
        filters,
        returning: None,
        ollp_predicted_surrogates: None,
        ollp_predicted_edges: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        // Filled in by the materialized-sum resolution pass.
        resolved_sum_targets: Vec::new(),
        declared_primary_key,
        system_time: nodedb_types::SystemTimeScope::Current,
        limit: None,
    }))
}

pub(crate) async fn build_range_scan(
    ctx: &DispatchCtx<'_>,
    fields: &TextFields,
    collection: &str,
) -> crate::Result<PhysicalPlan> {
    let field = fields
        .field
        .clone()
        .ok_or_else(|| bad_req("missing 'field'"))?;
    let limit = super::requested_limit(fields)?;
    Ok(PhysicalPlan::Document(DocumentOp::RangeScan {
        collection: QualifiedCollection::new(ctx.database_id(), collection),
        field,
        lower: fields.lower_bound.clone(),
        upper: fields.upper_bound.clone(),
        limit,
        rls_filters: Vec::new(),
        with_valid_time: false,
    }))
}

pub(crate) async fn build_batch_insert(
    ctx: &DispatchCtx<'_>,
    fields: &TextFields,
    collection: &str,
) -> crate::Result<PhysicalPlan> {
    refuse_crdt_set_write(ctx, collection, "a native batch insert")?;
    let batch_docs = fields
        .documents
        .as_ref()
        .ok_or_else(|| bad_req("missing 'documents' array for batch insert"))?;
    if batch_docs.is_empty() {
        return Err(bad_req("documents array is empty"));
    }
    // Every row's identity in one batch at the collection's home.
    let pks: Vec<&[u8]> = batch_docs.iter().map(|d| d.id.as_bytes()).collect();
    let surrogates = super::helpers::assign_surrogates(ctx, collection, &pks).await?;
    let body_identity = BodyIdentity::of(
        collection_type(ctx, collection)?.as_ref(),
        declared_primary_key(ctx, collection)?,
    );
    let mut documents: Vec<(String, Vec<u8>)> = Vec::with_capacity(batch_docs.len());
    for d in batch_docs {
        // Each document is a native object, so every field keeps its exact
        // type into storage.
        if !matches!(d.fields, Value::Object(_)) {
            let ty = d.fields.type_name();
            return Err(bad_req(format!(
                "batch document '{}': fields hold {ty}, expected an object",
                d.id
            )));
        }
        let body = zerompk::to_msgpack_vec(&d.fields).map_err(|e| {
            msgpack_err(format!(
                "batch document '{}': native body encode failed: {e}",
                d.id
            ))
        })?;
        super::generated_gate::refuse_generated_body(ctx, collection, &body)?;
        let value_bytes = body_identity.apply(collection, &body, &d.id)?;
        documents.push((d.id.clone(), value_bytes));
    }
    Ok(PhysicalPlan::Document(DocumentOp::BatchInsert {
        collection: QualifiedCollection::new(ctx.database_id(), collection),
        // The native text protocol carries no valid time: each row is
        // valid for all time.
        valid_times: vec![ValidTimeBounds::ALL_TIME; documents.len()],
        documents,
        // A batch insert inserts: a key already stored is refused.
        if_absent: false,
        surrogates,
        // See `build_point_put`.
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        deferred_sum_targets: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    }))
}

pub(crate) async fn build_update(
    ctx: &DispatchCtx<'_>,
    fields: &TextFields,
    collection: &str,
) -> crate::Result<PhysicalPlan> {
    let doc_id = require_doc_id(fields)?;
    let raw_updates = fields
        .updates
        .as_ref()
        .ok_or_else(|| bad_req("missing 'updates'"))?;
    if collection_is_crdt(ctx, collection)? {
        return crdt_update(ctx, collection, doc_id, raw_updates).await;
    }
    let updates: Vec<(String, UpdateValue)> = raw_updates
        .iter()
        .map(|(f, b)| (f.clone(), UpdateValue::Literal(b.clone())))
        .collect();
    let pk_bytes = doc_id.as_bytes().to_vec();
    let surrogate = super::helpers::existing_surrogate(ctx, collection, &pk_bytes).await?;
    Ok(PhysicalPlan::Document(DocumentOp::PointUpdate {
        collection: QualifiedCollection::new(ctx.database_id(), collection),
        document_id: doc_id,
        surrogate,
        pk_bytes,
        updates,
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        resolved_sum_targets: Vec::new(),
        // Read from the catalog so a declared PRIMARY KEY refuses a
        // NULL/omitted value the same way under this protocol as under SQL.
        declared_primary_key: declared_primary_key(ctx, collection)?,
        // The native text protocol carries no valid time: the row keeps its
        // interval.
        valid_time: ValidTimeChange::default(),
    }))
}

/// A collection scan, routed by the collection's engine like the point ops
/// above: a document scan reads the sparse store only, so every other engine
/// takes its own scan builder. A spatial collection's plain scan is the
/// columnar scan; the geometry query is `SpatialScan`.
pub(crate) async fn build_scan(
    ctx: &DispatchCtx<'_>,
    fields: &TextFields,
    collection: &str,
) -> crate::Result<PhysicalPlan> {
    match collection_type(ctx, collection)? {
        Some(CollectionType::KeyValue(_)) => {
            return super::kv::build_scan(ctx, fields, collection).await;
        }
        Some(CollectionType::Columnar(ColumnarProfile::Timeseries { .. })) => {
            return super::timeseries::build_scan(ctx, fields, collection).await;
        }
        Some(CollectionType::Columnar(_)) => {
            return super::columnar::build_scan(ctx, fields, collection).await;
        }
        Some(CollectionType::Document(_)) | None => {}
    }
    let limit = super::requested_limit(fields)?;
    let filters = fields.filters.clone().unwrap_or_default();
    Ok(PhysicalPlan::Document(DocumentOp::Scan {
        collection: QualifiedCollection::new(ctx.database_id(), collection),
        limit,
        offset: 0,
        sort_keys: Vec::new(),
        filters,
        rls_filters: Vec::new(),
        distinct: false,
        projection: Vec::new(),
        computed_columns: Vec::new(),
        window_functions: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        prefilter: None,
    }))
}

pub(crate) async fn build_upsert(
    ctx: &DispatchCtx<'_>,
    fields: &TextFields,
    collection: &str,
) -> crate::Result<PhysicalPlan> {
    let doc_id = require_doc_id(fields)?;
    let value = fields.data.as_deref().unwrap_or_default();
    super::generated_gate::refuse_generated_body(ctx, collection, value)?;
    let declared_key = declared_primary_key(ctx, collection)?;
    if collection_is_crdt(ctx, collection)? {
        return crdt_put(
            ctx,
            collection,
            doc_id,
            value,
            declared_key,
            ValidTimeChange::default(),
        )
        .await;
    }
    let value = BodyIdentity::of(collection_type(ctx, collection)?.as_ref(), declared_key)
        .apply(collection, value, &doc_id)?;
    let surrogate = super::helpers::assign_surrogate(ctx, collection, doc_id.as_bytes()).await?;
    Ok(PhysicalPlan::Document(DocumentOp::Upsert {
        collection: QualifiedCollection::new(ctx.database_id(), collection),
        document_id: doc_id,
        value,
        // The native text protocol carries no ON CONFLICT clause; plain
        // merge semantics apply.
        on_conflict_updates: Vec::new(),
        surrogate,
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        // See `build_point_put`.
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        // No valid time: an absent key stores all time, a stored key keeps
        // its interval.
        valid_time: None,
        on_conflict_valid_time: ValidTimeChange::default(),
    }))
}

/// Build a full-replace CRDT row write for native put and upsert.
async fn crdt_put(
    ctx: &DispatchCtx<'_>,
    collection: &str,
    doc_id: String,
    body: &[u8],
    declared_primary_key: Option<String>,
    valid_time: ValidTimeChange,
) -> crate::Result<PhysicalPlan> {
    let surrogate = super::helpers::assign_surrogate(ctx, collection, doc_id.as_bytes()).await?;
    crdt_put_plan(
        ctx,
        CrdtPut {
            collection,
            document_id: doc_id,
            body,
            declared_primary_key,
            surrogate,
            valid_time,
        },
    )
}

/// Build a partial-merge CRDT row update for a native field update.
async fn crdt_update(
    ctx: &DispatchCtx<'_>,
    collection: &str,
    doc_id: String,
    raw_updates: &[(String, Vec<u8>)],
) -> crate::Result<PhysicalPlan> {
    let declared_pk = declared_primary_key(ctx, collection)?;
    let id_col = declared_pk
        .as_deref()
        .unwrap_or(nodedb_types::DEFAULT_IDENTITY_COLUMN);
    let mut field_map = std::collections::HashMap::with_capacity(raw_updates.len());
    for (field, bytes) in raw_updates {
        let val = nodedb_types::value_from_msgpack(bytes)
            .map_err(|e| bad_req(format!("update field '{field}': {e}")))?;
        if field == id_col
            && nodedb_types::value_to_pk_string(&val).as_deref() != Some(doc_id.as_str())
        {
            let constraint = if declared_pk.is_some() && matches!(val, Value::Null) {
                "not_null"
            } else {
                "primary_key_immutable"
            };
            return Err(crate::Error::RejectedConstraint {
                collection: collection.to_string(),
                constraint: constraint.to_string(),
                detail: format!("cannot change primary key '{id_col}' of '{collection}'"),
            });
        }
        field_map.insert(field.clone(), val);
    }
    let encoded = encode_fields_body(&field_map)
        .map_err(|e| msgpack_err(format!("document '{doc_id}': {e}")))?;
    super::generated_gate::refuse_generated_body(ctx, collection, &encoded)?;
    let surrogate = super::helpers::assign_surrogate(ctx, collection, doc_id.as_bytes()).await?;
    Ok(PhysicalPlan::Crdt(CrdtOp::DocUpsert {
        collection: QualifiedCollection::new(ctx.database_id(), collection),
        document_id: doc_id,
        fields: encoded,
        surrogate,
        partial: true,
        verb: CrdtWriteVerb::Update,
        valid_time: ValidTimeChange::default(),
        returning: None,
        rls_filters: Vec::new(),
    }))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::bridge::dispatch::Dispatcher;
    use crate::control::planner::context::QueryContext;
    use crate::control::security::catalog::StoredCollection;
    use crate::control::security::catalog::collection_constraints::FieldDefinition;
    use crate::control::security::identity::{
        AuthMethod, AuthenticatedIdentity, DatabaseSet, Role,
    };
    use crate::control::security::request_scope::RequestAuthScope;
    use crate::control::security::risk::RiskConfig;
    use crate::control::server::shared::session::SessionStore;
    use crate::control::state::SharedState;
    use crate::types::{DatabaseId, TenantId};
    use crate::wal::WalManager;
    use nodedb_physical::physical_plan::decode_fields_body;
    use nodedb_types::protocol::BatchDocument;
    use nodedb_types::{CollectionKey, Surrogate};

    use super::*;

    struct TestFixture {
        state: Arc<SharedState>,
        identity: AuthenticatedIdentity,
        query_ctx: QueryContext,
        sessions: SessionStore,
        peer_addr: std::net::SocketAddr,
        _dir: tempfile::TempDir,
    }

    impl TestFixture {
        fn new() -> Self {
            let dir = tempfile::tempdir().expect("tempdir");
            let wal = Arc::new(
                WalManager::open_for_testing(&dir.path().join("doc-plan.wal")).expect("wal"),
            );
            let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
            let state = SharedState::new_with_risk_config(dispatcher, wal, RiskConfig::default())
                .expect("shared state");
            {
                let catalog = state.credentials.catalog();
                let plain = StoredCollection::stamped_for_test(1, "plain", "owner");
                catalog
                    .put_collection(DatabaseId::DEFAULT, &plain)
                    .expect("put plain");

                let mut crdt = StoredCollection::stamped_for_test(1, "crdt_coll", "owner");
                crdt.crdt = true;
                catalog
                    .put_collection(DatabaseId::DEFAULT, &crdt)
                    .expect("put crdt");

                let mut crdt_gen = StoredCollection::stamped_for_test(1, "crdt_gen", "owner");
                crdt_gen.crdt = true;
                crdt_gen.declared_primary_key = vec!["sku".to_string()];
                crdt_gen.field_defs.push(FieldDefinition {
                    name: "tax".to_string(),
                    field_type: String::new(),
                    default_expr: String::new(),
                    value_expr: String::new(),
                    assert_expr: String::new(),
                    readonly: false,
                    sequence_name: None,
                    is_generated: true,
                    generated_deps: Vec::new(),
                });
                catalog
                    .put_collection(DatabaseId::DEFAULT, &crdt_gen)
                    .expect("put crdt_gen");
            }
            for coll in ["plain", "crdt_coll", "crdt_gen"] {
                state
                    .surrogate_assigner
                    .bind_many(
                        CollectionKey::from_bare(DatabaseId::DEFAULT, coll),
                        TenantId::new(1),
                        &[(b"d1", Surrogate::new(10)), (b"d2", Surrogate::new(11))],
                    )
                    .expect("bind surrogates");
            }
            let identity = AuthenticatedIdentity::new_regular(
                1,
                "owner",
                TenantId::new(1),
                AuthMethod::ApiKey,
                vec![Role::ReadWrite],
                Some(DatabaseId::DEFAULT),
                DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
            );
            let query_ctx = QueryContext::for_state_with_lease(&state);
            let sessions = SessionStore::new();
            let peer_addr = "127.0.0.1:40000".parse().expect("socket addr");
            Self {
                state,
                identity,
                query_ctx,
                sessions,
                peer_addr,
                _dir: dir,
            }
        }

        fn ctx(&self) -> DispatchCtx<'_> {
            let scope = RequestAuthScope::for_database(
                &self.identity,
                self.state.auth_stores(),
                DatabaseId::DEFAULT,
            )
            .expect("scope");
            DispatchCtx {
                state: &self.state,
                identity: &self.identity,
                scope,
                query_ctx: &self.query_ctx,
                sessions: &self.sessions,
                peer_addr: &self.peer_addr,
            }
        }
    }

    #[tokio::test]
    async fn batch_insert_refuses_crdt_collection_and_keeps_plain_collection() {
        let fx = TestFixture::new();
        let ctx = fx.ctx();
        let fields = TextFields {
            documents: Some(vec![
                BatchDocument {
                    id: "d1".into(),
                    fields: Value::Object([("name".into(), Value::String("Alice".into()))].into()),
                },
                BatchDocument {
                    id: "d2".into(),
                    fields: Value::Object([("name".into(), Value::String("Bob".into()))].into()),
                },
            ]),
            ..Default::default()
        };

        let err = build_batch_insert(&ctx, &fields, "crdt_coll")
            .await
            .unwrap_err();
        assert!(
            matches!(err, crate::Error::BadRequest { ref detail } if detail.contains("CRDT collection")),
            "expected BadRequest refusing batch insert on CRDT, got {err:?}"
        );

        let plan = build_batch_insert(&ctx, &fields, "plain")
            .await
            .expect("plain batch insert");
        assert!(matches!(
            plan,
            PhysicalPlan::Document(DocumentOp::BatchInsert { .. })
        ));
    }

    #[tokio::test]
    async fn update_routes_to_partial_crdt_doc_upsert_and_guards_pk_and_generated() {
        let fx = TestFixture::new();
        let ctx = fx.ctx();
        let title_bytes = nodedb_types::value_to_msgpack(&Value::String("updated".into()))
            .expect("encode update value");
        let fields = TextFields {
            document_id: Some("d1".into()),
            updates: Some(vec![("title".into(), title_bytes)]),
            ..Default::default()
        };

        let crdt_plan = build_update(&ctx, &fields, "crdt_coll")
            .await
            .expect("crdt update");
        match crdt_plan {
            PhysicalPlan::Crdt(CrdtOp::DocUpsert {
                document_id,
                fields: body,
                surrogate,
                partial,
                verb,
                ..
            }) => {
                assert_eq!(document_id, "d1");
                assert_eq!(surrogate, Surrogate::new(10));
                assert!(partial);
                assert_eq!(verb, CrdtWriteVerb::Update);
                let decoded = decode_fields_body(&body).expect("decode fields");
                assert_eq!(decoded.get("title"), Some(&Value::String("updated".into())));
            }
            other => panic!("expected partial CrdtOp::DocUpsert, got {other:?}"),
        }

        // Plain collection stays on DocumentOp::PointUpdate.
        let plain_plan = build_update(&ctx, &fields, "plain")
            .await
            .expect("plain update");
        assert!(matches!(
            plain_plan,
            PhysicalPlan::Document(DocumentOp::PointUpdate { .. })
        ));

        // Changing identity column on CRDT update is refused.
        let bad_id_bytes =
            nodedb_types::value_to_msgpack(&Value::String("d2".into())).expect("encode bad pk");
        let bad_pk = TextFields {
            document_id: Some("d1".into()),
            updates: Some(vec![("id".into(), bad_id_bytes)]),
            ..Default::default()
        };
        assert!(matches!(
            build_update(&ctx, &bad_pk, "crdt_coll").await,
            Err(crate::Error::RejectedConstraint { ref constraint, .. }) if constraint == "primary_key_immutable"
        ));

        // Setting declared PRIMARY KEY to NULL on CRDT update is refused as not_null.
        let null_pk_bytes = nodedb_types::value_to_msgpack(&Value::Null).expect("encode null pk");
        let null_pk = TextFields {
            document_id: Some("d1".into()),
            updates: Some(vec![("sku".into(), null_pk_bytes)]),
            ..Default::default()
        };
        assert!(matches!(
            build_update(&ctx, &null_pk, "crdt_gen").await,
            Err(crate::Error::RejectedConstraint { ref constraint, .. }) if constraint == "not_null"
        ));

        // Updating a generated column on CRDT update is refused.
        let tax_bytes = nodedb_types::value_to_msgpack(&Value::Integer(5)).expect("encode tax");
        let gen_update = TextFields {
            document_id: Some("d1".into()),
            updates: Some(vec![("tax".into(), tax_bytes)]),
            ..Default::default()
        };
        assert!(matches!(
            build_update(&ctx, &gen_update, "crdt_gen").await,
            Err(crate::Error::RejectedConstraint { ref constraint, .. }) if constraint == "generated_always"
        ));
    }

    #[tokio::test]
    async fn upsert_routes_to_full_crdt_doc_upsert() {
        let fx = TestFixture::new();
        let ctx = fx.ctx();
        let body = br#"{"name":"Alice","count":3}"#.to_vec();
        let fields = TextFields {
            document_id: Some("d1".into()),
            data: Some(body),
            ..Default::default()
        };

        let crdt_plan = build_upsert(&ctx, &fields, "crdt_coll")
            .await
            .expect("crdt upsert");
        match crdt_plan {
            PhysicalPlan::Crdt(CrdtOp::DocUpsert {
                document_id,
                fields: encoded,
                surrogate,
                partial,
                verb,
                ..
            }) => {
                assert_eq!(document_id, "d1");
                assert_eq!(surrogate, Surrogate::new(10));
                assert!(!partial);
                assert_eq!(verb, CrdtWriteVerb::Upsert);
                let decoded = decode_fields_body(&encoded).expect("decode fields");
                assert_eq!(decoded.get("id"), Some(&Value::String("d1".into())));
                assert_eq!(decoded.get("name"), Some(&Value::String("Alice".into())));
            }
            other => panic!("expected full CrdtOp::DocUpsert, got {other:?}"),
        }

        // Plain collection stays on DocumentOp::Upsert.
        let plain_plan = build_upsert(&ctx, &fields, "plain")
            .await
            .expect("plain upsert");
        assert!(matches!(
            plain_plan,
            PhysicalPlan::Document(DocumentOp::Upsert { .. })
        ));
    }
}
