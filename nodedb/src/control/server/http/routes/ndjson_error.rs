// SPDX-License-Identifier: BUSL-1.1

//! In-band NDJSON error lines.
//!
//! Every NDJSON error line is `{"error": "...", "code": "NDB-<n>"}` plus a
//! newline. The code is the public error code an HTTP JSON error body
//! carries, so a client tells error classes apart without parsing the text.

use nodedb_types::NodeDbError;

use crate::control::gateway::GatewayErrorMap;

/// The error object for `e`: the gateway message and the public code.
pub(super) fn error_value(e: &crate::Error) -> serde_json::Value {
    let (_status, message) = GatewayErrorMap::to_http(e);
    coded_value(&message, &crate::error_classify::classify(e))
}

/// The NDJSON error line for `e`.
pub(super) fn error_line(e: &crate::Error) -> String {
    line(error_value(e))
}

/// The NDJSON error line for a [`RunnerError`], preserving statement context
/// and public error code.
pub(super) fn runner_error_line(
    e: &crate::control::server::shared::request_runner::RunnerError,
    tenant_id: crate::types::TenantId,
) -> String {
    let msg = e.format_gateway_message(tenant_id);
    let code = e.public_code(tenant_id);
    line(serde_json::json!({ "error": msg, "code": code.to_string() }))
}

/// The NDJSON error line for `e`, with `context` before its message. The
/// code stays the error's own.
pub(super) fn error_line_in_context(context: &str, e: &crate::Error) -> String {
    let (_status, message) = GatewayErrorMap::to_http(e);
    line(coded_value(
        &format!("{context}: {message}"),
        &crate::error_classify::classify(e),
    ))
}

/// The NDJSON error line for a shaping error, with the shaper's own code.
pub(super) fn shape_error_line(e: &NodeDbError) -> String {
    line(coded_value(e.message(), e))
}

/// `{"error": message, "code": "NDB-<n>"}`, the code taken from `coded`.
fn coded_value(message: &str, coded: &NodeDbError) -> serde_json::Value {
    serde_json::json!({ "error": message, "code": coded.code().to_string() })
}

/// One NDJSON line: the object and a newline.
fn line(value: serde_json::Value) -> String {
    format!("{value}\n")
}

#[cfg(test)]
#[path = "ndjson_error_tests.rs"]
mod tests;
