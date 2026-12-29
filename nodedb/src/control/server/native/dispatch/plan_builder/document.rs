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
        lower_inclusive: true,
        upper_inclusive: false,
        ascending: true,
        codec_encoded: false,
        filters: Vec::new(),
        offset: 0,
        sys_cutoff: None,
        projection: Vec::new(),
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
#[path = "document_tests.rs"]
mod tests;
