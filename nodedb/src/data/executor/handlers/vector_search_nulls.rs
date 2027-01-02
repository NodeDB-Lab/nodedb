// SPDX-License-Identifier: BUSL-1.1

//! Append rows whose vector column is `NULL` after indexed vector hits.
//!
//! Only non-`NULL` vectors live in `VectorCollection`, so a `VectorSearch`
//! would otherwise drop rows whose vector column is `NULL`. The executor
//! appends matching `NULL`-vector rows only when `hits.len() < top_k` (or when
//! `top_k` is `None`), leaving bounded `ASC` ANN searches that already filled
//! `top_k` untouched.

use std::collections::HashSet;

use nodedb_query::scan_filter::ScanFilter;
use nodedb_types::Value;

use super::super::response_codec::VectorSearchHit;
use super::hybrid_key::HybridFusionKey;
use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;

/// Decode serialized RLS/residual filter bytes for a vector search.
pub(super) fn decode_search_filters(
    bytes: &[u8],
    label: &str,
) -> Result<Vec<ScanFilter>, ErrorCode> {
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    zerompk::from_msgpack(bytes).map_err(|e| ErrorCode::Internal {
        detail: format!("vector search {label} filter decode: {e}"),
    })
}

/// Answer a search against an empty vector index by returning matching
/// `NULL`-vector rows (if any).
#[allow(clippy::too_many_arguments)]
pub(super) fn empty_index_null_response(
    core: &CoreLoop,
    task: &ExecutionTask,
    database_id: u64,
    tid: u64,
    collection: &str,
    field_name: &str,
    top_k: Option<usize>,
    attach_body: bool,
    rls_filters: &[u8],
    filters: &[u8],
    filter_bitmap: Option<&nodedb_types::SurrogateBitmap>,
) -> Response {
    let rls = match decode_search_filters(rls_filters, "rls") {
        Ok(f) => f,
        Err(code) => return core.response_error(task, code),
    };
    let residual = match decode_search_filters(filters, "residual") {
        Ok(f) => f,
        Err(code) => return core.response_error(task, code),
    };
    let mut null_hits = Vec::new();
    let deadline = crate::data::executor::deadline::DeadlineCheck::for_task(task);
    if let Err(e) = core.append_null_vector_hits(
        NullVectorAppend {
            database_id,
            tid,
            collection,
            field_name,
            top_k,
            attach_body,
            rls: &rls,
            residual: &residual,
            filter_bitmap,
            deadline: &deadline,
        },
        &mut null_hits,
    ) {
        return core.response_error(task, e);
    }
    super::vector_search::encode_hits_response(core, task, &null_hits)
}

/// Parameters for [`CoreLoop::append_null_vector_hits`].
pub(super) struct NullVectorAppend<'a> {
    pub database_id: u64,
    pub tid: u64,
    pub collection: &'a str,
    pub field_name: &'a str,
    pub top_k: Option<usize>,
    pub attach_body: bool,
    pub rls: &'a [ScanFilter],
    pub residual: &'a [ScanFilter],
    /// Optional surrogate prefilter bitmap (e.g. from PK equality / `IN`).
    /// When `Some`, rows outside the bitmap are never appended.
    pub filter_bitmap: Option<&'a nodedb_types::SurrogateBitmap>,
    pub deadline: &'a crate::data::executor::deadline::DeadlineCheck,
}

impl CoreLoop {
    /// Append collection rows whose `field_name` column is missing or `NULL`,
    /// filtered fail-closed by `filter_bitmap`, `rls`, then `residual`, up to
    /// `top_k`.
    ///
    /// Emitted rows carry `distance: f32::NAN`. Both `response_translate`
    /// (`serde_json::json!`) and `response_codec::search_hits` decode `NaN`
    /// as `NULL` so SQL ordering places them `NULLS LAST` for `ASC` and
    /// `NULLS FIRST` for `DESC`.
    pub(super) fn append_null_vector_hits(
        &self,
        params: NullVectorAppend<'_>,
        hits: &mut Vec<VectorSearchHit>,
    ) -> crate::Result<()> {
        let NullVectorAppend {
            database_id,
            tid,
            collection,
            field_name,
            top_k,
            attach_body,
            rls,
            residual,
            filter_bitmap,
            deadline,
        } = params;
        if field_name.is_empty() {
            return Ok(());
        }
        if let Some(limit) = top_k
            && hits.len() >= limit
        {
            return Ok(());
        }
        // `vector_primary` collections store their primary vector in the index;
        // rows cannot hold a NULL primary vector there.
        if self
            .vector_primary_field(database_id, tid, collection)
            .is_some()
        {
            return Ok(());
        }
        // Resolve declared primary-key column once before scanning.
        let pk_col = self.identity_column(database_id, tid, collection);
        let mut seen_ids: HashSet<String> = hits
            .iter()
            .filter_map(|hit| {
                hit.doc_id.clone().or_else(|| {
                    hit.body
                        .as_deref()
                        .and_then(decode_row_object)
                        .and_then(|map| extract_row_id(&map, &pk_col))
                })
            })
            .collect();
        let crs = self.crs_context();
        let mut pending: Vec<VectorSearchHit> = Vec::new();
        self.scan_collection_for_each(database_id, tid, collection, |row_id, bytes| {
            if deadline.expired() {
                return Err(crate::Error::DataPlane(deadline.error_code()));
            }
            if let Some(limit) = top_k
                && hits.len().saturating_add(pending.len()) >= limit
            {
                return Ok(());
            }
            if seen_ids.contains(row_id) {
                return Ok(());
            }
            if let Some(bm) = filter_bitmap
                && !nodedb_types::StorageKey::parse(row_id)
                    .is_some_and(|k| bm.contains(k.surrogate()))
            {
                return Ok(());
            }
            let Some(map) = decode_row_object(bytes) else {
                return Ok(());
            };
            if !matches!(map.get(field_name), None | Some(Value::Null)) {
                return Ok(());
            }
            let row_id_value = extract_row_id(&map, &pk_col).unwrap_or_else(|| row_id.to_string());
            let hit = VectorSearchHit {
                id: HybridFusionKey::Headless(u32::MAX),
                distance: f32::NAN,
                doc_id: Some(row_id_value.clone()),
                body: Some(bytes.to_vec()),
            };
            if (!rls.is_empty() || !residual.is_empty())
                && super::vector_search_window::passing(
                    std::slice::from_ref(&hit),
                    rls,
                    residual,
                    &crs,
                )? == 0
            {
                return Ok(());
            }
            seen_ids.insert(row_id.to_string());
            seen_ids.insert(row_id_value);
            pending.push(VectorSearchHit {
                body: attach_body.then_some(bytes.to_vec()),
                ..hit
            });
            Ok(())
        })?;
        hits.extend(pending);
        Ok(())
    }
}

/// Decode one normalized row body in a single pass using the repository's
/// first-byte format dispatcher (`doc_format::decode_document_value`).
fn decode_row_object(bytes: &[u8]) -> Option<std::collections::HashMap<String, Value>> {
    match crate::data::executor::doc_format::decode_document_value(bytes).ok()? {
        Value::Object(map) => Some(map),
        _ => None,
    }
}

fn extract_row_id(map: &std::collections::HashMap<String, Value>, pk_col: &str) -> Option<String> {
    match map.get(pk_col) {
        Some(Value::String(s)) => Some(s.clone()),
        Some(Value::Integer(i)) => Some(i.to_string()),
        _ => None,
    }
}
