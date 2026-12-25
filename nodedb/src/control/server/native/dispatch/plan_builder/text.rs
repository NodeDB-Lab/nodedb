// SPDX-License-Identifier: BUSL-1.1

//! Text search plan builders.

use nodedb_types::protocol::TextFields;
use nodedb_types::text_search::TextSearchParams;
use nodedb_types::{QualifiedCollection, SurrogateBitmap};

use crate::bridge::envelope::PhysicalPlan;
use crate::control::server::native::dispatch::DispatchCtx;
use nodedb_physical::physical_plan::TextOp;

/// The query options a request names. An absent field takes its
/// [`TextSearchParams::default`] value, the default of SQL `text_match` and
/// of every `text_search` client.
fn search_params(fields: &TextFields) -> TextSearchParams {
    let defaults = TextSearchParams::default();
    TextSearchParams {
        mode: fields.text_mode.unwrap_or(defaults.mode),
        fuzzy: fields.fuzzy.unwrap_or(defaults.fuzzy),
    }
}

/// Refuse a text read of `field` that no ready full-text index on
/// `collection` serves, by the rule the SQL planner applies.
fn check_text_read(
    ctx: &DispatchCtx<'_>,
    collection: &str,
    field: Option<&str>,
) -> crate::Result<()> {
    crate::control::planner::catalog_adapter::check_text_read(
        ctx.state.credentials.catalog(),
        ctx.database_id().as_u64(),
        ctx.identity.tenant_id.as_u64(),
        collection,
        field,
    )
}

pub(crate) async fn build_search(
    ctx: &DispatchCtx<'_>,
    fields: &TextFields,
    collection: &str,
) -> crate::Result<PhysicalPlan> {
    let query_text = fields
        .query_text
        .as_ref()
        .ok_or_else(|| crate::Error::BadRequest {
            detail: "missing 'query_text'".to_string(),
        })?;
    let top_k = fields.top_k.unwrap_or(10) as usize;
    let params = search_params(fields);
    // An absent or empty field reads the whole-document index.
    let field = fields.field.clone().filter(|f| !f.is_empty());
    check_text_read(ctx, collection, field.as_deref())?;

    // The allowed ids restrict the candidates before ranking: an id bound to
    // no row names no candidate.
    let prefilter = match &fields.allowed_ids {
        Some(ids) if ids.is_empty() => Some(SurrogateBitmap::new()),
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

    Ok(PhysicalPlan::Text(TextOp::Search {
        collection: QualifiedCollection::new(ctx.database_id(), collection),
        field,
        query: query_text.to_string(),
        top_k,
        mode: params.mode,
        fuzzy: params.fuzzy,
        prefilter,
        filters: Vec::new(),
        rls_filters: Vec::new(),
        scores: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
    }))
}

pub(crate) async fn build_hybrid_search(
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
    let query_text = fields
        .query_text
        .as_ref()
        .ok_or_else(|| crate::Error::BadRequest {
            detail: "missing 'query_text'".to_string(),
        })?;
    let top_k = fields.top_k.unwrap_or(10) as usize;
    let raw_weight = fields.vector_weight.unwrap_or(0.5);
    let weight = if raw_weight <= 0.0 || raw_weight >= 1.0 {
        0.5
    } else {
        raw_weight
    };
    let base_k = 60.0_f64;
    let k_vector = if weight > 0.01 {
        base_k / weight
    } else {
        base_k * 100.0
    };
    let text_weight = 1.0 - weight;
    let k_text = if text_weight > 0.01 {
        base_k / text_weight
    } else {
        base_k * 100.0
    };
    let rrf_k = (k_vector, k_text);
    let ef_search = fields.ef_search.unwrap_or(0) as usize;
    let params = search_params(fields);
    check_text_read(ctx, collection, None)?;

    Ok(PhysicalPlan::Text(TextOp::HybridSearch {
        collection: QualifiedCollection::new(ctx.database_id(), collection),
        // `field` names the vector column; absent keys the default index.
        vector_field: fields.field.clone().unwrap_or_default(),
        query_vector: query_vector.clone(),
        // The native frame names no text column: the text leg reads the
        // whole-document index.
        text_field: None,
        query_text: query_text.clone(),
        filters: Vec::new(),
        top_k,
        ef_search,
        mode: params.mode,
        fuzzy: params.fuzzy,
        rrf_k,
        filter_bitmap: None,
        rls_filters: Vec::new(),
        // Native-protocol path: the wire schema does not carry a
        // SELECT-style alias. Falls back to the executor's default name.
        score_alias: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    }))
}

#[cfg(test)]
#[path = "text_tests.rs"]
mod tests;
