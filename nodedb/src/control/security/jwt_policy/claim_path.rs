// SPDX-License-Identifier: BUSL-1.1

//! The one claim resolver every claim-consuming path uses to turn a configured
//! claim name into a value from a verified token's payload.
//!
//! `JwtClaims::extra` captures the payload's non-standard claims flattened at
//! the top level, so a plain map lookup can only ever see the outermost keys.
//! Real providers nest what NodeDB needs — Keycloak puts roles under
//! `realm_access.roles` — which is why resolution is a path walk, not a lookup.
//!
//! Resolution order, and why:
//!
//! 1. **Exact top-level key first.** Claim names legally contain dots and
//!    colons (`cognito:groups`, `custom:namespace.field`). Trying the literal
//!    key before splitting keeps those working and removes the need for an
//!    escaping syntax an operator would have to learn (and get wrong).
//! 2. **Then dot-split traversal.** `a.b.c` walks nested JSON objects. Only
//!    objects are traversed; a non-object mid-path resolves to nothing.
//!
//! A literal key therefore always shadows a traversal that would reach a
//! different value — the operator wrote the exact name the provider emits.

use std::collections::HashMap;

/// Resolve `path` against a token's extended claims.
///
/// Returns the exact top-level claim named `path` when one exists, otherwise
/// walks `path` split on `.` through nested JSON objects.
pub fn resolve_claim<'a>(
    extra: &'a HashMap<String, serde_json::Value>,
    path: &str,
) -> Option<&'a serde_json::Value> {
    if let Some(value) = extra.get(path) {
        return Some(value);
    }

    let mut segments = path.split('.');
    let mut current = extra.get(segments.next()?)?;
    for segment in segments {
        current = current.as_object()?.get(segment)?;
    }
    Some(current)
}

/// Interpret a claim value as a list of strings: either a JSON array of
/// strings or a single string. Anything else yields `None`.
///
/// Providers are inconsistent about this shape for the same logical claim —
/// one emits `"groups": "admin"`, the next `"groups": ["admin", "ops"]` — so
/// every consumer of a name-valued claim reads it through here rather than
/// accepting only one of the two.
pub fn string_list(value: &serde_json::Value) -> Option<Vec<String>> {
    match value {
        serde_json::Value::String(single) => Some(vec![single.clone()]),
        serde_json::Value::Array(items) => Some(
            items
                .iter()
                .filter_map(|item| item.as_str().map(str::to_owned))
                .collect(),
        ),
        _ => None,
    }
}

#[cfg(test)]
#[path = "claim_path_tests.rs"]
mod tests;
