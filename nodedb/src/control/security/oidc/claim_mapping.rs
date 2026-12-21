// SPDX-License-Identifier: BUSL-1.1

//! Pure claim-mapping logic: maps JWT claims to NodeDB databases and roles.
//!
//! No I/O, no state. Called by `verify_bearer_token` after the token has been
//! cryptographically verified.

use crate::control::security::catalog::oidc_providers::StoredClaimMappingRule;
use crate::control::security::jwt::JwtClaims;
use crate::control::security::jwt_policy::{resolve_claim, string_list};

/// Result of applying claim-mapping rules to a verified JWT.
#[derive(Debug, Clone, Default)]
pub struct ClaimMappingResult {
    /// Default database ID for the session. `None` = no claim-mapping override;
    /// the caller falls back to the user's stored default.
    pub default_database: Option<u64>,
    /// Database IDs the session may access, in addition to the default.
    pub accessible_databases: Vec<u64>,
    /// Role names granted by the matching rules.
    pub roles: Vec<String>,
}

/// Apply `rules` to `claims` and return the merged `ClaimMappingResult`.
///
/// Rules are evaluated in order. The **first** matching rule that sets a
/// `default_database` wins for that field. `add_databases` and `add_roles`
/// accumulate across all matching rules.
///
/// `claim_value = "*"` matches any non-empty claim value.
///
/// A claim may carry one string or an array of them (`cognito:groups`, `aud`),
/// and a rule matches when ANY element matches. Names are resolved through the
/// shared claim resolver, so nested paths (`realm_access.roles`) work here
/// exactly as they do in `[auth.jwt.claims]` remapping.
pub fn apply_claim_mapping(
    claims: &JwtClaims,
    rules: &[StoredClaimMappingRule],
) -> ClaimMappingResult {
    let mut result = ClaimMappingResult::default();

    for rule in rules {
        // Resolve the actual claim values from the JWT payload.
        let actual_values: Option<Vec<String>> = match rule.claim_name.as_str() {
            "sub" => Some(vec![claims.sub.clone()]),
            "iss" => Some(vec![claims.iss.clone()]),
            "aud" => Some(claims.aud.clone()),
            other => resolve_claim(&claims.extra, other).and_then(string_list),
        };

        let Some(values) = actual_values else {
            continue;
        };

        // Match: exact value or wildcard. Equality is per element and exact —
        // never a substring or prefix test, so a rule for one value cannot be
        // satisfied by an unrelated value that merely contains it.
        let matches = if rule.claim_value == "*" {
            values.iter().any(|value| !value.is_empty())
        } else {
            values.iter().any(|value| value == &rule.claim_value)
        };

        if !matches {
            continue;
        }

        // First matching rule that sets a default_database wins.
        if result.default_database.is_none()
            && let Some(db_id) = rule.default_database
        {
            result.default_database = Some(db_id);
        }

        // Accumulate accessible databases.
        for &db_id in &rule.add_databases {
            if !result.accessible_databases.contains(&db_id) {
                result.accessible_databases.push(db_id);
            }
        }

        // Accumulate roles.
        for role in &rule.add_roles {
            if !result.roles.contains(role) {
                result.roles.push(role.clone());
            }
        }
    }

    result
}

#[cfg(test)]
#[path = "claim_mapping_tests.rs"]
mod tests;
