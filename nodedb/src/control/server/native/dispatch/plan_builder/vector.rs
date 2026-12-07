// SPDX-License-Identifier: BUSL-1.1

//! Vector engine plan builders.

use nodedb_types::protocol::TextFields;
use nodedb_types::vector_distance::DistanceMetric;
use nodedb_types::{QualifiedCollection, SurrogateBitmap};

use super::super::DispatchCtx;
use crate::bridge::envelope::PhysicalPlan;
use nodedb_physical::physical_plan::VectorOp;

pub(crate) async fn build_search(
    ctx: &DispatchCtx<'_>,
    fields: &TextFields,
    collection: &str,
) -> crate::Result<PhysicalPlan> {
    let query_vector = fields
        .query_vector
        .as_ref()
        .ok_or_else(|| crate::Error::BadRequest {
            detail: "missing 'query_vector'".to_string(),
        })?;
    let top_k = fields.top_k.unwrap_or(10) as usize;
    let ef_search = fields.ef_search.unwrap_or(0) as usize;
    let field_name = fields.field_name.clone().unwrap_or_default();
    // The allowed ids restrict the candidates before ranking: an id bound to
    // no row names no candidate.
    let filter_bitmap = match &fields.allowed_ids {
        Some(ids) => {
            let pks: Vec<&[u8]> = ids.iter().map(|id| id.as_bytes()).collect();
            let surrogates = super::helpers::existing_surrogates(ctx, collection, &pks).await?;
            Some(
                surrogates
                    .into_iter()
                    .flatten()
                    .collect::<SurrogateBitmap>(),
            )
        }
        None => None,
    };
    // The metadata filter fills the residual-filter slot a SQL `WHERE`
    // fills, so it narrows the candidates before the top-k cut.
    let filters = match fields.filters.as_deref() {
        Some(bytes) => super::vector_filter::residual_filters(ctx, collection, bytes)?,
        None => Vec::new(),
    };

    Ok(PhysicalPlan::Vector(VectorOp::Search {
        collection: QualifiedCollection::new(ctx.database_id(), collection),
        query_vector: query_vector.clone(),
        top_k,
        ef_search,
        // The native protocol has no SQL operator context; use the collection
        // default metric (L2 as the wire sentinel — the Data Plane will apply
        // the collection-configured metric when these match).
        metric: DistanceMetric::L2,
        filter_bitmap,
        field_name,
        rls_filters: Vec::new(),
        filters,
        inline_prefilter_plan: None,
        // The native protocol carries primitive top_k / ef_search fields
        // directly; advanced ANN tuning (quantization, oversample, target
        // recall, …) is exposed only through the SQL planner today. A
        // default-valued struct keeps the wire shape uniform until the
        // native fields gain matching options.
        ann_options: Default::default(),
        skip_payload_fetch: false,
        payload_filters: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
    }))
}

pub(crate) async fn build_batch_insert(
    ctx: &DispatchCtx<'_>,
    fields: &TextFields,
    collection: &str,
) -> crate::Result<PhysicalPlan> {
    let batch_vectors = fields
        .vectors
        .as_ref()
        .ok_or_else(|| crate::Error::BadRequest {
            detail: "missing 'vectors' array for batch insert".to_string(),
        })?;

    if batch_vectors.is_empty() {
        return Err(crate::Error::BadRequest {
            detail: "vectors array is empty".to_string(),
        });
    }
    // A batch whose vectors name their ids writes each as a row under its
    // id, as a single `VectorInsert` does. Only a batch naming no id is a
    // headless index insert.
    if super::vector_row::batch_is_keyed(batch_vectors)? {
        return super::vector_row::build_row_batch(ctx, fields, collection, batch_vectors).await;
    }
    let dim = batch_vectors[0].embedding.len();
    let vectors: Vec<Vec<f32>> = batch_vectors.iter().map(|v| v.embedding.clone()).collect();

    // Headless batch: no vector names an id, so each gets a fresh anonymous
    // surrogate.
    let assigner = &ctx.state.surrogate_assigner;
    let surrogates = assigner
        .assign_anonymous_many(
            nodedb_types::CollectionKey::from_bare(ctx.database_id(), collection),
            ctx.tenant_id(),
            vectors.len(),
        )
        .await?;

    Ok(PhysicalPlan::Vector(VectorOp::BatchInsert {
        collection: QualifiedCollection::new(ctx.database_id(), collection),
        vectors,
        dim,
        surrogates,
    }))
}

pub(crate) async fn build_insert(
    ctx: &DispatchCtx<'_>,
    fields: &TextFields,
    collection: &str,
) -> crate::Result<PhysicalPlan> {
    let vector = fields
        .vector
        .as_ref()
        .or(fields.query_vector.as_ref())
        .ok_or_else(|| crate::Error::BadRequest {
            detail: "missing 'vector'".to_string(),
        })?
        .clone();
    // Fields in `data` make this a row write: the vector and the fields land
    // as one row under the request's document id.
    if let Some(body) = fields.data.as_deref() {
        return super::vector_row::build_row_insert(ctx, fields, collection, vector, body).await;
    }
    let dim = vector.len();
    let field_name = fields.field_name.clone().unwrap_or_default();

    let assigner = &ctx.state.surrogate_assigner;
    let (surrogate, pk_bytes) = match fields.document_id.as_deref() {
        Some(pk) if !pk.is_empty() => (
            super::helpers::assign_surrogate(ctx, collection, pk.as_bytes()).await?,
            Some(pk.as_bytes().to_vec()),
        ),
        _ => (
            assigner
                .assign_anonymous(
                    nodedb_types::CollectionKey::from_bare(ctx.database_id(), collection),
                    ctx.tenant_id(),
                )
                .await?,
            None,
        ),
    };

    Ok(PhysicalPlan::Vector(VectorOp::Insert {
        collection: QualifiedCollection::new(ctx.database_id(), collection),
        vector,
        dim,
        field_name,
        surrogate,
        pk_bytes,
        provenance: None,
    }))
}

pub(crate) async fn build_multi_search(
    ctx: &DispatchCtx<'_>,
    fields: &TextFields,
    collection: &str,
) -> crate::Result<PhysicalPlan> {
    let query_vector = fields
        .query_vector
        .as_ref()
        .ok_or_else(|| crate::Error::BadRequest {
            detail: "missing 'query_vector'".to_string(),
        })?;
    let top_k = fields.top_k.unwrap_or(10) as usize;
    let ef_search = fields.ef_search.unwrap_or(0) as usize;

    Ok(PhysicalPlan::Vector(VectorOp::MultiSearch {
        collection: QualifiedCollection::new(ctx.database_id(), collection),
        query_vector: query_vector.clone(),
        top_k,
        ef_search,
        filter_bitmap: None,
        rls_filters: Vec::new(),
        filters: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
    }))
}

pub(crate) async fn build_delete(
    ctx: &DispatchCtx<'_>,
    fields: &TextFields,
    collection: &str,
) -> crate::Result<PhysicalPlan> {
    let vector_id_wire = fields.vector_id.ok_or_else(|| crate::Error::BadRequest {
        detail: "missing 'vector_id'".to_string(),
    })?;
    let vector_id: u32 = vector_id_wire
        .try_into()
        .map_err(|_| crate::Error::BadRequest {
            detail: "vector_id exceeds 32-bit surrogate space".to_string(),
        })?;

    Ok(PhysicalPlan::Vector(VectorOp::Delete {
        collection: QualifiedCollection::new(ctx.database_id(), collection),
        vector_id,
    }))
}
