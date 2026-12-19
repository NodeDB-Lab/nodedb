// SPDX-License-Identifier: Apache-2.0

//! Native full-text search via direct `OpCode::TextSearch`.
//!
//! Sends `FID_ALLOWED_IDS = 92` and optional `FID_REQUEST_AUTH = 99` directly,
//! avoiding a `DESCRIBE` round-trip and SQL parse/plan on every search.

use std::collections::HashSet;

use nodedb_types::error::NodeDbResult;
use nodedb_types::protocol::{OpCode, TextFields};
use nodedb_types::result::SearchResult;
use nodedb_types::text_search::TextSearchParams;

use super::core::{NativeClient, with_pooled_conn_request_auth};
use crate::native::connection::check_error;
use crate::row_decode::decode_search_hits;
use crate::search_sql::text_hit_source;

impl NativeClient {
    /// Execute a full-text search via direct `OpCode::TextSearch` with an
    /// optional per-request actor JWT (`FID_REQUEST_AUTH = 99`).
    #[allow(clippy::too_many_arguments)]
    pub async fn text_search_with_request_auth(
        &self,
        collection: &str,
        field: &str,
        query: &str,
        top_k: usize,
        params: TextSearchParams,
        allowed_ids: Option<&HashSet<String>>,
        request_auth: Option<&str>,
    ) -> NodeDbResult<Vec<SearchResult>> {
        if allowed_ids.is_some_and(HashSet::is_empty) || top_k == 0 {
            return Ok(Vec::new());
        }
        let request = build_text_search_request(
            collection,
            field,
            query,
            top_k,
            &params,
            allowed_ids,
            request_auth,
        );
        let resp = with_pooled_conn_request_auth!(self, request_auth.is_some(), |conn| {
            match conn.send(OpCode::TextSearch, request.clone()).await {
                Ok(resp) => check_error(&resp).map(|()| resp),
                Err(e) => Err(e),
            }
        })?;
        decode_search_hits(
            &text_hit_source(collection),
            resp.columns.as_deref().unwrap_or_default(),
            resp.rows.as_deref().unwrap_or_default(),
        )
    }

    pub(super) async fn text_search_impl(
        &self,
        collection: &str,
        field: &str,
        query: &str,
        top_k: usize,
        params: TextSearchParams,
        allowed_ids: Option<&HashSet<String>>,
    ) -> NodeDbResult<Vec<SearchResult>> {
        self.text_search_with_request_auth(
            collection,
            field,
            query,
            top_k,
            params,
            allowed_ids,
            None,
        )
        .await
    }
}

fn build_text_search_request(
    collection: &str,
    field: &str,
    query: &str,
    top_k: usize,
    params: &TextSearchParams,
    allowed_ids: Option<&HashSet<String>>,
    request_auth: Option<&str>,
) -> TextFields {
    let field = (!field.is_empty()).then(|| field.to_string());
    let allowed_ids = allowed_ids.map(|ids| ids.iter().cloned().collect());
    TextFields {
        collection: Some(collection.to_string()),
        field,
        query_text: Some(query.to_string()),
        top_k: Some(top_k.min(u32::MAX as usize) as u32),
        text_mode: Some(params.mode),
        fuzzy: Some(params.fuzzy),
        allowed_ids,
        request_auth: request_auth.map(str::to_string),
        ..Default::default()
    }
}
