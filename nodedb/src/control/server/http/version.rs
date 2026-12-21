// SPDX-License-Identifier: BUSL-1.1

//! Fixed Content-Type for all HTTP JSON responses: application/vnd.nodedb.v1+json.

use axum::http::HeaderValue;
use axum::response::Response;

pub const CONTENT_TYPE_V1: &str = "application/vnd.nodedb.v1+json; charset=utf-8";

/// Stamp the canonical NodeDB v1 vendor Content-Type onto any JSON response.
///
/// Used as an `axum::middleware::map_response` layer on all `/v1/` JSON routes.
/// Non-JSON routes (SSE, WebSocket, plain-text probes) are kept on a separate
/// sub-router that does not carry this layer and are therefore unaffected.
pub async fn stamp_content_type(mut response: Response) -> Response {
    response.headers_mut().insert(
        axum::http::header::CONTENT_TYPE,
        HeaderValue::from_static(CONTENT_TYPE_V1),
    );
    response
}

// ─── Unit tests ──────────────────────────────────────────────────────────────

#[cfg(test)]
#[path = "version_tests.rs"]
mod tests;
