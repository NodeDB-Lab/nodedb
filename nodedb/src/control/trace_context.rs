// SPDX-License-Identifier: BUSL-1.1

//! End-to-end trace propagation across all planes.
//!
//! Ensures `trace_id` flows from:
//! 1. Client request (HTTP header `traceparent` / `X-Trace-ID` or pgwire parameter)
//! 2. Control Plane (DataFusion planning, routing)
//! 3. SPSC bridge envelope (`Request.trace_id` field)
//! 4. Data Plane execution (CoreLoop logging)
//! 5. Network hops (cluster transport `ExecuteRequest`)
//!
//! If the client doesn't supply a trace ID, one is generated via
//! `TraceId::generate()`.

use nodedb_types::TraceId;

/// Generate a fresh, random `TraceId`.
pub fn generate_trace_id() -> TraceId {
    TraceId::generate()
}

/// Extract a `TraceId` from HTTP request headers.
///
/// Priority order:
/// 1. W3C `traceparent` (full 16-byte trace ID extracted from the 32-hex field).
/// 2. `X-Trace-ID` (32 hex chars interpreted as 16 bytes).
/// 3. Generate a fresh ID.
pub fn extract_from_headers(headers: &axum::http::HeaderMap) -> TraceId {
    // 1. W3C traceparent: "00-<32hex>-<16hex>-<2hex>"
    if let Some(val) = headers.get("traceparent")
        && let Ok(s) = val.to_str()
        && let Some((tid, _sid, _flags)) = TraceId::from_traceparent(s)
    {
        return tid;
    }

    // 2. X-Trace-ID: 32 lowercase hex chars.
    if let Some(val) = headers.get("x-trace-id")
        && let Ok(s) = val.to_str()
        && let Ok(tid) = s.parse::<TraceId>()
    {
        return tid;
    }

    // 3. No trace ID supplied — generate one.
    TraceId::generate()
}

/// Extract a `TraceId` from a pgwire startup parameter map.
///
/// PostgreSQL clients can pass custom parameters during connection:
/// `options=-c trace_id=<32 hex chars>`
pub fn extract_from_pgwire_params(params: &std::collections::HashMap<String, String>) -> TraceId {
    if let Some(val) = params.get("trace_id")
        && let Ok(tid) = val.parse::<TraceId>()
    {
        return tid;
    }
    TraceId::generate()
}

/// Create a tracing span with the `trace_id` attached via its `Display` form
/// (32 lowercase hex chars).
///
/// ```ignore
/// let span = trace_context::make_span(trace_id, "query");
/// async { ... }.instrument(span).await;
/// ```
pub fn make_span(trace_id: TraceId, operation: &str) -> tracing::Span {
    tracing::info_span!("op", trace_id = %trace_id, operation)
}

#[cfg(test)]
#[path = "trace_context_tests.rs"]
mod tests;
