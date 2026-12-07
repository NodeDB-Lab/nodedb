// SPDX-License-Identifier: BUSL-1.1

//! NDJSON HTTP response builder for statements handled by the neutral DDL router.

use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};

use crate::control::security::identity::AuthenticatedIdentity;
use crate::types::DatabaseId;

use super::super::super::auth::AppState;
use super::super::neutral_ddl::try_neutral_ddl_rows;
use super::super::result_shape::ddl_error_to_api;
use super::ndjson_response::{ndjson_response, rows_to_ndjson};

/// Dispatch `sql` via the neutral DDL router and encode its NDJSON response, or
/// return `None` when the statement belongs to the SQL planner.
pub(super) async fn neutral_ddl_response(
    state: &AppState,
    identity: &AuthenticatedIdentity,
    sql: &str,
    database_id: DatabaseId,
    rate_limit_headers: &HeaderMap,
) -> Option<Response> {
    let answer = try_neutral_ddl_rows(&state.shared, identity, sql, database_id).await?;
    Some(match answer {
        Ok(rows) => ndjson_response(rows_to_ndjson(rows), rate_limit_headers.clone()),
        Err(error) => ddl_error_to_api(error).into_response(),
    })
}
