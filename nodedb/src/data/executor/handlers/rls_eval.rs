// SPDX-License-Identifier: BUSL-1.1

//! Data Plane RLS filter evaluation for post-fetch / post-candidate operations.
//!
//! The Control Plane injects serialized `ScanFilter` bytes into physical plan
//! `rls_filters` fields. This module deserializes and evaluates those filters
//! against documents fetched by the Data Plane.
//!
//! **Security contract**: If `rls_filters` is non-empty and the document does
//! not pass all filters, the handler MUST return `NOT_FOUND` (no info leak).
//! Empty `rls_filters` means no RLS policies apply — allow unconditionally.

use nodedb_query::Edge;
use nodedb_types::Value;

use crate::bridge::scan_filter::ScanFilter;

/// Evaluate RLS filters against a JSON document.
///
/// Returns `true` if the document passes all RLS filters (or if no filters).
/// Returns `false` if any filter rejects the document (caller must deny).
///
/// Used by the write gate over the JSON post-images the update paths build.
pub fn rls_check_document(
    rls_filters: &[u8],
    doc: &serde_json::Value,
    crs: &nodedb_crs::CrsContext<'_>,
) -> bool {
    if rls_filters.is_empty() {
        return true;
    }
    check_value(rls_filters, &Value::from(doc.clone()), crs)
}

/// Evaluate RLS filters against a typed `Value` document.
///
/// Same contract as [`rls_check_document`]. The policy reads native fields directly.
pub fn rls_check_value(rls_filters: &[u8], doc: &Value, crs: &nodedb_crs::CrsContext<'_>) -> bool {
    if rls_filters.is_empty() {
        return true;
    }
    check_value(rls_filters, doc, crs)
}

/// Evaluate RLS filters against raw MessagePack document bytes.
///
/// Decode the native document once, then evaluate its filters.
/// Return `false` when decoding or evaluation fails.
pub fn rls_check_msgpack_bytes(
    rls_filters: &[u8],
    doc_bytes: &[u8],
    crs: &nodedb_crs::CrsContext<'_>,
) -> bool {
    if rls_filters.is_empty() {
        return true;
    }
    match crate::data::executor::doc_format::decode_document_value(doc_bytes) {
        Ok(doc) => check_value(rls_filters, &doc, crs),
        Err(error) => {
            tracing::warn!(%error, "RLS document decode failed — denying access");
            false
        }
    }
}

/// Decode the compiled filters and match them against one native
/// document. RLS is a security boundary, so it fails closed: an undecodable
/// filter payload or a division/modulo-by-zero inside a filter denies rather
/// than propagating a query error, so a malformed or adversarial predicate
/// can never distinguish "row exists but errors" from "row doesn't exist".
fn check_value(rls_filters: &[u8], doc: &Value, crs: &nodedb_crs::CrsContext<'_>) -> bool {
    let filters: Vec<ScanFilter> = match zerompk::from_msgpack(rls_filters) {
        Ok(f) => f,
        Err(_) => {
            tracing::warn!("RLS filter deserialization failed — denying access");
            return false;
        }
    };
    match ScanFilter::all_truth(&filters, doc, crs) {
        Ok(truth) => Edge::Policy.admits(truth),
        Err(e) => {
            tracing::warn!(error = %e, "RLS filter evaluation failed — denying access");
            false
        }
    }
}

#[cfg(test)]
#[path = "rls_eval_tests.rs"]
mod tests;
