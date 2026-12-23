// SPDX-License-Identifier: BUSL-1.1

//! Shared HTTP query-result shaping helper.
//!
//! Routes every HTTP query result path (materialized JSON, materialized
//! NDJSON) and the WebSocket SQL statement through the protocol-neutral [`shape_response_materialized`]
//! core — the same shaping pgwire and native use — so HTTP SELECT rows are
//! KV-wrapped, vector-translated, decoded, scan-envelope-unwrapped, and
//! projected identically to the other two protocols. Non-row plan kinds
//! (`Execution`, `DmlResult`) come back as [`HttpShaped::Passthrough`]; the
//! caller keeps its existing raw decode/base64 fallback for those.

use axum::http::StatusCode;

use crate::control::server::response_shape::cell::row_to_wire_json;
use crate::control::server::response_shape::compose::{ShapeOutcome, shape_response_materialized};
use crate::control::server::response_shape::request::MaterializedShapeRequest;
use crate::control::server::response_shape::types::PlanKind;
use crate::control::server::shared::request_runner::{
    RunnerCause, RunnerError, format_statement_at,
};
use crate::control::server::shared::statement_exec::{StatementAt, StatementError};
use nodedb_types::{NodeDbError, TenantId};

use super::super::auth::ApiError;
use super::ndjson_error::shape_error_line;

/// Map a DDL error to the HTTP error the client reads.
pub(super) fn ddl_error_to_api(error: crate::control::server::shared::ddl::DdlError) -> ApiError {
    let status = crate::control::gateway::GatewayErrorMap::sqlstate_to_http(&error.sqlstate);
    ApiError::Coded {
        status: axum::http::StatusCode::from_u16(status)
            .unwrap_or(axum::http::StatusCode::INTERNAL_SERVER_ERROR),
        message: error.message,
        code: error.code,
        cause: error.cause,
    }
}

/// Map a [`RunnerError`] onto [`ApiError`], preserving status, code, cause,
/// detail line, and statement position context.
pub(super) fn runner_error_to_api(error: RunnerError, tenant_id: TenantId) -> ApiError {
    let inner = error.into_parts();
    let at = inner.at;
    let sql = inner.sql;
    let mut api = match inner.cause {
        RunnerCause::Ddl(ddl) => ddl_error_to_api(ddl),
        RunnerCause::Engine(e) => ApiError::from(e),
        RunnerCause::Statement(stmt) => match stmt {
            StatementError::Shape(node) => shape_error_to_api(node),
            other => ApiError::from(other.into_error(tenant_id)),
        },
    };
    prefix_api_error(&mut api, at, &sql);
    api
}

fn prefix_api_error(api: &mut ApiError, at: Option<StatementAt>, sql: &str) {
    if at.is_none() {
        return;
    }
    let message = match api {
        ApiError::Unauthorized(m)
        | ApiError::Forbidden(m)
        | ApiError::BadRequest(m)
        | ApiError::Internal(m)
        | ApiError::HttpStatus(_, m)
        | ApiError::RateLimited { message: m, .. }
        | ApiError::Overloaded { message: m, .. }
        | ApiError::Detailed { message: m, .. }
        | ApiError::Coded { message: m, .. } => m,
    };
    *message = format_statement_at(at, sql, message);
}

/// Map a shaping error to the HTTP error the client reads, keeping its
/// numeric code. The status follows the SQLSTATE the code renders on
/// pgwire, through the one gateway status table. A per-row refusal, such as
/// an unknown sequence or a division by zero, answers its client class.
/// An internal error answers `500`.
pub(super) fn shape_error_to_api(e: NodeDbError) -> ApiError {
    let code = e.code();
    let state = crate::control::server::pgwire::types::error_map::numeric_code_to_sqlstate(code);
    let status = StatusCode::from_u16(crate::control::gateway::GatewayErrorMap::sqlstate_to_http(
        state,
    ))
    .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    ApiError::Coded {
        status,
        message: e.message().to_string(),
        code,
        cause: e.cause().map(|cause| Box::new(cause.clone())),
    }
}

/// Outcome of shaping one Data-Plane payload for an HTTP response.
pub(super) enum HttpShaped {
    /// Row-producing plan kinds, already decoded, envelope-unwrapped, and
    /// (when a projection applies) column-selected, together with their headers.
    Rows {
        columns: Vec<String>,
        rows: Vec<serde_json::Value>,
    },
    /// Tag/execution plan kinds — the caller keeps its existing raw
    /// decode/base64 behavior for these.
    Passthrough,
}

/// Whether a payload adds no row to a statement's JSON rows: an empty payload
/// of a plan that answers a tag or a count. An empty row payload is still
/// shaped, so it keeps its column headers.
pub(super) fn adds_no_row(payload: &[u8], plan_kind: PlanKind) -> bool {
    payload.is_empty()
        && matches!(
            plan_kind,
            PlanKind::Execution | PlanKind::DmlResult(_) | PlanKind::DmlResultByOp
        )
}

/// Shape one Data-Plane payload for HTTP, mirroring the pgwire/native
/// materialized-shaping call site.
pub(super) async fn shape_http_payload(
    request: MaterializedShapeRequest<'_>,
) -> Result<HttpShaped, NodeDbError> {
    match shape_response_materialized(request).await? {
        // Each row map is already keyed by `ShapedRows::cell_keys`, so it
        // serializes to JSON key for key, each typed cell converted at this
        // edge. When two output columns share a name the later one carries a
        // `_<n>` suffix (`SELECT w.id, b.id` → `{"id": …, "id_1": …}`) — a
        // JSON object cannot repeat a key, and dropping the duplicate would
        // silently lose a projected column.
        ShapeOutcome::Rows(shaped) => Ok(HttpShaped::Rows {
            columns: shaped.columns,
            rows: shaped
                .rows
                .iter()
                .map(|row| serde_json::Value::Object(row_to_wire_json(row)))
                .collect(),
        }),
        ShapeOutcome::Passthrough => Ok(HttpShaped::Passthrough),
    }
}

/// Decode a Data-Plane payload to JSON for a `Passthrough` result (writes /
/// tags): MessagePack first, then JSON passthrough, then base64 as a last
/// resort for undecodable binary payloads. Matches the pre-shaping-core raw
/// behavior of the materialized JSON handler exactly.
pub(super) fn passthrough_json_row(payload: &[u8]) -> serde_json::Value {
    if let Ok(val) = nodedb_types::json_from_msgpack(payload) {
        return val;
    }
    if let Ok(val) = sonic_rs::from_slice::<serde_json::Value>(payload) {
        return val;
    }
    use base64::Engine;
    let encoded = base64::engine::general_purpose::STANDARD.encode(payload);
    serde_json::json!({ "data": encoded })
}

/// Append a `Passthrough` payload (writes / tags) to an NDJSON buffer as one
/// line per top-level JSON array element, or one line for a non-array
/// payload. Matches the pre-shaping-core raw behavior of the materialized
/// NDJSON handler exactly.
pub(super) fn passthrough_to_ndjson(payload: &[u8], ndjson: &mut String) {
    let json_str = crate::data::executor::response_codec::decode_payload_to_json(payload);
    if json_str.trim_start().starts_with('[') {
        for lv in sonic_rs::to_array_iter(json_str.as_str()).flatten() {
            ndjson.push_str(lv.as_raw_str());
            ndjson.push('\n');
        }
    } else {
        ndjson.push_str(&json_str);
        ndjson.push('\n');
    }
}

/// Shape one payload and append it to an NDJSON buffer: one line per row, a
/// passthrough payload as [`passthrough_to_ndjson`] writes it, or one
/// `{"error": "...", "code": "NDB-<n>"}` line when shaping fails. Returns
/// the rows it counts for metering.
pub(super) async fn append_ndjson_payload(
    ndjson: &mut String,
    request: MaterializedShapeRequest<'_>,
) -> u64 {
    let payload = request.payload;
    match shape_http_payload(request).await {
        Ok(HttpShaped::Rows { rows, .. }) => {
            let count = rows.len() as u64;
            for row in rows {
                ndjson.push_str(&row.to_string());
                ndjson.push('\n');
            }
            count
        }
        Ok(HttpShaped::Passthrough) => {
            passthrough_to_ndjson(payload, ndjson);
            1
        }
        Err(e) => {
            ndjson.push_str(&shape_error_line(&e));
            0
        }
    }
}

/// Render protocol-neutral DDL results to JSON rows.
///
/// Status and empty results keep their prior JSON shapes (`{type, tag}` /
/// `{type: "empty"}`). Row-returning results (SHOW / EXPLAIN / introspection)
/// emit one JSON object per row instead of a stub note — HTTP can return
/// DDL/SHOW rows directly.
pub(super) fn ddl_results_to_json(
    results: Vec<crate::control::server::shared::ddl::DdlResult>,
) -> Vec<serde_json::Value> {
    crate::control::server::shared::request_runner::render_ddl_results_json(results)
}

/// Render protocol-neutral DDL results to column headers and JSON rows.
pub(super) fn ddl_results_to_table_json(
    results: Vec<crate::control::server::shared::ddl::DdlResult>,
) -> crate::control::server::shared::request_runner::RenderedRequestJson {
    crate::control::server::shared::request_runner::render_ddl_table_json(results)
}

#[cfg(test)]
#[path = "result_shape_tests.rs"]
mod tests;
