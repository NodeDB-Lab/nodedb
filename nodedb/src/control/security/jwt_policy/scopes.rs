// SPDX-License-Identifier: BUSL-1.1

//! Scope declaration enforcement for verified JWTs.
//!
//! Authority over what a scope *grants* belongs to the scope-grant machinery,
//! which derives every effective scope from `ScopeGrantStore` and discards
//! claim-supplied scope state during enrichment. What nothing else covers is
//! the token *carrying* a scope name this server has never defined: RLS
//! predicates referencing `$auth.permissions` read that array verbatim, so an
//! undefined name reaches predicate evaluation unchallenged.
//!
//! `[auth.jwt] enforce_scopes = true` closes that: a token whose `permissions`
//! claim names a scope absent from `ScopeStore` is refused at authentication.

use crate::control::security::jwt::JwtClaims;
use crate::control::security::scope::store::ScopeStore;
use crate::types::TenantId;

/// Reject a verified token carrying a scope this server has not defined.
///
/// Inert when `enabled` is false. A token with no `permissions` claim, or one
/// that is not an array of strings, declares no scopes and passes.
pub fn enforce_declared_scopes(
    enabled: bool,
    scope_defs: &ScopeStore,
    claims: &JwtClaims,
    tenant_id: TenantId,
) -> crate::Result<()> {
    if !enabled {
        return Ok(());
    }
    let Some(permissions) = claims.extra.get("permissions").and_then(|v| v.as_array()) else {
        return Ok(());
    };

    for permission in permissions {
        let Some(scope) = permission.as_str() else {
            return Err(crate::Error::RejectedAuthz {
                tenant_id,
                resource: "JWT permissions claim contains a non-string scope".into(),
            });
        };
        if scope_defs.get(scope).is_none() {
            return Err(crate::Error::RejectedAuthz {
                tenant_id,
                resource: format!("JWT declares undefined scope '{scope}'"),
            });
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "scopes_tests.rs"]
mod tests;
