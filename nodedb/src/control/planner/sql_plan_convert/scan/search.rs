// SPDX-License-Identifier: BUSL-1.1

//! Vector / text / hybrid search converters and the array-prefilter plan
//! builder shared across them.

use crate::bridge::envelope::PhysicalPlan;
use crate::types::TenantId;
use nodedb_physical::physical_plan::*;

use super::super::filter::serialize_filters;
use super::super::scan_params::{
    HybridSearchParams, HybridSearchTripleParams, SparseSearchParams, VectorSearchParams,
};
use super::super::value::sql_value_to_nodedb_value as sql_value_to_value;
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

pub(in crate::control::planner::sql_plan_convert) fn convert_vector_search(
    p: VectorSearchParams<'_>,
) -> crate::Result<Vec<PhysicalTask>> {
    let collection_key = nodedb_types::CollectionKey::from_bare(p.ctx.database_id, p.collection);
    let qualified_collection =
        nodedb_types::QualifiedCollection::new(p.ctx.database_id, p.collection);
    let vshard = collection_key.vshard();
    let filter_bytes = serialize_filters(p.filters)?;
    let inline_prefilter_plan = match p.array_prefilter {
        Some(pref) => Some(Box::new(build_array_prefilter_plan(
            pref,
            p.tenant_id,
            p.ctx,
            p.system_time,
        )?)),
        None => p.index_prefilter.map(|pref| {
            Box::new(build_index_prefilter_plan(
                pref,
                p.ctx.database_id,
                p.collection,
                p.system_time,
            ))
        }),
    };
    let ann_options = p.ann_options.to_runtime();
    let filter_bitmap = match p.pk_prefilter {
        Some(keys) => Some(pk_prefilter_bitmap(p.ctx, collection_key, keys)?),
        None => None,
    };
    let payload_filters: Vec<nodedb_types::PayloadAtom> = p
        .payload_filters
        .iter()
        .map(sql_atom_to_value_atom)
        .collect();
    Ok(vec![PhysicalTask {
        tenant_id: p.tenant_id,
        vshard_id: vshard,
        database_id: p.ctx.database_id,
        plan: PhysicalPlan::Vector(VectorOp::Search {
            collection: qualified_collection,
            query_vector: p.query_vector.to_vec(),
            top_k: *p.top_k,
            ef_search: *p.ef_search,
            metric: *p.metric,
            filter_bitmap,
            field_name: p.field.to_string(),
            rls_filters: Vec::new(),
            filters: filter_bytes,
            inline_prefilter_plan,
            ann_options,
            skip_payload_fetch: p.skip_payload_fetch,
            payload_filters,
            system_time: p.system_time,
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }])
}

/// The surrogates `keys` are bound to in `collection`, as the candidate
/// bitmap of a vector search. A key bound to no row names no candidate, so
/// keys that name no row yield an empty bitmap: the search returns nothing.
fn pk_prefilter_bitmap(
    ctx: &super::super::convert::ConvertContext,
    collection: nodedb_types::CollectionKey<'_>,
    keys: &[nodedb_sql::types::SqlValue],
) -> crate::Result<nodedb_types::SurrogateBitmap> {
    let mut bitmap = nodedb_types::SurrogateBitmap::new();
    for key in keys {
        let pk_bytes = super::super::value::sql_value_to_string(key).into_bytes();
        if let Some(surrogate) = ctx.surrogate_for_existing_pk(collection, &pk_bytes)? {
            bitmap.insert(surrogate);
        }
    }
    Ok(bitmap)
}

pub(in crate::control::planner::sql_plan_convert) fn convert_sparse_search(
    p: SparseSearchParams<'_>,
) -> crate::Result<Vec<PhysicalTask>> {
    let collection_key = nodedb_types::CollectionKey::from_bare(p.database_id, p.collection);
    let qualified_collection = nodedb_types::QualifiedCollection::new(p.database_id, p.collection);
    let vshard = collection_key.vshard();
    Ok(vec![PhysicalTask {
        tenant_id: p.tenant_id,
        vshard_id: vshard,
        database_id: p.database_id,
        plan: PhysicalPlan::Vector(VectorOp::SparseSearch {
            collection: qualified_collection,
            field_name: p.field.to_string(),
            query_entries: p.query_entries.to_vec(),
            top_k: *p.top_k,
            filters: serialize_filters(p.filters)?,
            rls_filters: Vec::new(),
            system_time: p.system_time,
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }])
}

fn sql_atom_to_value_atom(a: &nodedb_sql::types::SqlPayloadAtom) -> nodedb_types::PayloadAtom {
    use nodedb_sql::types::SqlPayloadAtom;
    match a {
        SqlPayloadAtom::Eq(f, v) => nodedb_types::PayloadAtom::Eq(f.clone(), sql_value_to_value(v)),
        SqlPayloadAtom::In(f, vs) => {
            nodedb_types::PayloadAtom::In(f.clone(), vs.iter().map(sql_value_to_value).collect())
        }
        SqlPayloadAtom::Range {
            field,
            low,
            low_inclusive,
            high,
            high_inclusive,
        } => nodedb_types::PayloadAtom::Range {
            field: field.clone(),
            low: low.as_ref().map(sql_value_to_value),
            low_inclusive: *low_inclusive,
            high: high.as_ref().map(sql_value_to_value),
            high_inclusive: *high_inclusive,
        },
    }
}

/// Lower an `IndexPrefilter` into the `DocumentOp::IndexLookup` sub-plan
/// that the vector search handler runs as its `inline_prefilter_plan`. The
/// lookup returns the rows whose indexed field equals the literal at the
/// search's cut, so the candidates and the ranked rows read one cut.
fn build_index_prefilter_plan(
    prefilter: &nodedb_sql::types::IndexPrefilter,
    database_id: crate::types::DatabaseId,
    collection: &str,
    system_time: nodedb_types::SystemTimeScope,
) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::IndexLookup {
        collection: nodedb_types::QualifiedCollection::new(database_id, collection),
        path: prefilter.field.clone(),
        value: super::super::value::sql_value_to_string(&prefilter.value),
        system_time,
    })
}

/// Lower an `ArrayPrefilter` (array name + slice AST) into the
/// `ArrayOp::SurrogateBitmapScan` sub-plan that the vector search handler
/// runs as its `inline_prefilter_plan`. The scan reads the array at the
/// search's cut, so the candidates and the ranked rows read one cut.
fn build_array_prefilter_plan(
    prefilter: &nodedb_sql::types::ArrayPrefilter,
    tenant_id: TenantId,
    ctx: &super::super::convert::ConvertContext,
    system_time: nodedb_types::SystemTimeScope,
) -> crate::Result<PhysicalPlan> {
    use nodedb_array::schema::ArraySchema;
    use nodedb_array::types::ArrayId;

    let array_catalog = ctx
        .array_catalog
        .as_ref()
        .ok_or_else(|| crate::Error::PlanError {
            detail: "array prefilter: no array catalog wired into convert context".into(),
        })?;
    let entry = {
        let cat = array_catalog.read().map_err(|_| crate::Error::PlanError {
            detail: "array catalog lock poisoned".into(),
        })?;
        cat.lookup_by_name_in_database(tenant_id, ctx.database_id, &prefilter.array_name)
            .ok_or_else(|| crate::Error::PlanError {
                detail: format!(
                    "array prefilter: array '{}' not found",
                    prefilter.array_name
                ),
            })?
    };
    let schema: ArraySchema =
        zerompk::from_msgpack(&entry.schema_msgpack).map_err(|e| crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!("array schema decode: {e}"),
        })?;

    let slice = super::super::array_fn_convert::helpers::resolve_slice(
        "array prefilter",
        &prefilter.array_name,
        &prefilter.slice,
        &schema,
    )?;
    let slice_msgpack =
        zerompk::to_msgpack_vec(&slice).map_err(|e| crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!("array slice encode: {e}"),
        })?;

    let aid = ArrayId::in_database(tenant_id, ctx.database_id, &prefilter.array_name);
    Ok(PhysicalPlan::Array(
        nodedb_physical::physical_plan::ArrayOp::SurrogateBitmapScan {
            array_id: aid,
            slice_msgpack,
            system_time,
        },
    ))
}

/// Refuse a score alias that overwrites the field a hybrid hit names its row by.
/// The hit carries the row under `doc_id`, so an alias of that name hides the
/// row's id.
fn check_score_alias(alias: Option<&str>) -> crate::Result<()> {
    match alias {
        Some("doc_id") => Err(crate::Error::BadRequest {
            detail: "score alias 'doc_id' names the field a hybrid hit identifies its row by; \
                     choose another alias"
                .to_owned(),
        }),
        _ => Ok(()),
    }
}

pub(in crate::control::planner::sql_plan_convert) fn convert_hybrid_search(
    p: HybridSearchParams<'_>,
) -> crate::Result<Vec<PhysicalTask>> {
    let HybridSearchParams {
        collection,
        vector_field,
        query_vector,
        text_field,
        query_text,
        filters,
        top_k,
        ef_search,
        vector_weight,
        mode,
        fuzzy,
        score_alias,
        tenant_id,
        database_id,
        system_time,
    } = p;
    check_score_alias(score_alias)?;
    let collection_key = nodedb_types::CollectionKey::from_bare(database_id, collection);
    let qualified_collection = nodedb_types::QualifiedCollection::new(database_id, collection);
    let vshard = collection_key.vshard();
    Ok(vec![PhysicalTask {
        tenant_id,
        vshard_id: vshard,
        database_id,
        plan: PhysicalPlan::Text(TextOp::HybridSearch {
            collection: qualified_collection,
            vector_field: vector_field.to_string(),
            query_vector: query_vector.to_vec(),
            text_field: text_field.map(str::to_owned),
            query_text: query_text.to_string(),
            filters: serialize_filters(filters)?,
            top_k: *top_k,
            ef_search: *ef_search,
            mode,
            fuzzy: *fuzzy,
            vector_weight: *vector_weight,
            filter_bitmap: None,
            rls_filters: Vec::new(),
            score_alias: score_alias.map(|s| s.to_string()),
            system_time,
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }])
}

pub(in crate::control::planner::sql_plan_convert) fn convert_hybrid_search_triple(
    p: HybridSearchTripleParams<'_>,
) -> crate::Result<Vec<PhysicalTask>> {
    let HybridSearchTripleParams {
        collection,
        vector_field,
        query_vector,
        text_field,
        query_text,
        filters,
        graph_seed_id,
        graph_depth,
        graph_edge_label,
        top_k,
        ef_search,
        mode,
        fuzzy,
        rrf_k,
        score_alias,
        tenant_id,
        database_id,
        system_time,
    } = p;
    check_score_alias(score_alias)?;
    let collection_key = nodedb_types::CollectionKey::from_bare(database_id, collection);
    let qualified_collection = nodedb_types::QualifiedCollection::new(database_id, collection);
    let vshard = collection_key.vshard();
    Ok(vec![PhysicalTask {
        tenant_id,
        vshard_id: vshard,
        database_id,
        plan: PhysicalPlan::Text(TextOp::HybridSearchTriple {
            collection: qualified_collection,
            vector_field: vector_field.to_string(),
            query_vector: query_vector.to_vec(),
            text_field: text_field.map(str::to_owned),
            query_text: query_text.to_string(),
            filters: serialize_filters(filters)?,
            graph_seed_id: graph_seed_id.to_string(),
            graph_depth: *graph_depth,
            graph_edge_label: graph_edge_label.clone(),
            top_k: *top_k,
            ef_search: *ef_search,
            mode,
            fuzzy: *fuzzy,
            rrf_k: *rrf_k,
            filter_bitmap: None,
            rls_filters: Vec::new(),
            score_alias: score_alias.map(|s| s.to_string()),
            system_time,
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }])
}
