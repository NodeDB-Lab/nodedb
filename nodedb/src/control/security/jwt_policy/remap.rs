// SPDX-License-Identifier: BUSL-1.1

//! Claim remapping: `[auth.jwt.claims]` renames a provider's claims onto the
//! fields NodeDB actually reads out of a verified token.
//!
//! Applied by the JWKS registry immediately after signature, issuer, audience,
//! and time validation, so every bearer route — HTTP static providers and
//! native/OIDC catalog providers alike — sees the same remapped claim set.
//!
//! A mapping entry is `"<provider claim name>" = "<NodeDB field>"`. The source
//! claim is left in place after the copy, so catalog claim-mapping rules that
//! reference a provider's own claim names keep matching.
//!
//! Source names are resolved by [`resolve_claim`], so a nested provider claim
//! (`"realm_access.roles"`) is reachable and a claim name that literally
//! contains a dot still resolves by exact match.

use std::collections::HashMap;

use crate::control::security::jwt::JwtClaims;
use crate::control::security::jwt_policy::{resolve_claim, string_list};

/// The fields a remap may target: everything NodeDB reads out of a verified
/// token when building session context, plus the `roles` claim consumed when
/// binding an identity.
///
/// Closed on purpose — a target outside this set would name a field no reader
/// consults, making the mapping silently inert. Config validation rejects it.
pub const REMAPPABLE_FIELDS: [&str; 12] = [
    "act",
    "email",
    "groups",
    "impersonated_by",
    "metadata",
    "org_id",
    "org_ids",
    "permissions",
    "roles",
    "scope_expires",
    "status",
    "tenant_key",
];

/// Validate a `[auth.jwt.claims]` table. Called from `JwtAuthConfig::validate`
/// so a mapping that could never take effect fails startup instead of leaving
/// the operator with a knob that does nothing.
///
/// Rejects targets outside [`REMAPPABLE_FIELDS`] and two sources competing for
/// one target (whose winner would depend on hash iteration order).
pub fn validate_claim_remap(map: &HashMap<String, String>) -> crate::Result<()> {
    let mut seen_targets: Vec<&str> = Vec::with_capacity(map.len());
    let mut sources: Vec<&String> = map.keys().collect();
    sources.sort();

    for source in sources {
        let target = &map[source];
        if !REMAPPABLE_FIELDS.contains(&target.as_str()) {
            return Err(crate::Error::Config {
                detail: format!(
                    "auth.jwt.claims maps '{source}' to unknown field '{target}'; \
                     NodeDB reads only {}",
                    REMAPPABLE_FIELDS.join(", ")
                ),
            });
        }
        if source.is_empty() {
            return Err(crate::Error::Config {
                detail: "auth.jwt.claims has an empty source claim name".into(),
            });
        }
        if seen_targets.contains(&target.as_str()) {
            return Err(crate::Error::Config {
                detail: format!(
                    "auth.jwt.claims maps more than one claim onto '{target}'; \
                     each NodeDB field may be the target of at most one claim"
                ),
            });
        }
        seen_targets.push(target.as_str());
    }
    Ok(())
}

/// Copy each mapped source claim onto the NodeDB field it names.
///
/// Sources absent from the token are skipped. Sources are processed in sorted
/// order so the result never depends on hash iteration order; config validation
/// already forbids two sources sharing one target.
pub fn remap_claims(map: &HashMap<String, String>, claims: &mut JwtClaims) {
    if map.is_empty() {
        return;
    }
    let mut sources: Vec<&String> = map.keys().collect();
    sources.sort();

    for source in sources {
        let target = &map[source];
        if source == target {
            continue;
        }
        let Some(value) = resolve_claim(&claims.extra, source).cloned() else {
            continue;
        };
        if target == "roles" {
            if let Some(roles) = string_list(&value) {
                claims.roles = roles;
            }
            continue;
        }
        claims.extra.insert(target.clone(), value);
    }
}

#[cfg(test)]
#[path = "remap_tests.rs"]
mod tests;
