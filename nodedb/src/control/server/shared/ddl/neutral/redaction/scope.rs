// SPDX-License-Identifier: BUSL-1.1

//! Shared gates for redaction-policy DDL: tenant authorization, the
//! array-collection rejection, and the status-result builder.

use crate::control::security::identity::{AuthenticatedIdentity, Role};
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};

/// Build a single-tag status result.
pub(super) fn status(command: &str) -> Vec<DdlResult> {
    vec![DdlResult::Status {
        command: command.to_string(),
        rows_affected: None,
    }]
}

/// Resolve and authorize the tenant scope for redaction administration.
///
/// Identical gate to RLS policy administration: tenant administrators may
/// manage only their authenticated tenant, and an explicit cross-tenant target
/// is reserved for superusers.
pub(super) fn authorize_redaction_scope(
    identity: &AuthenticatedIdentity,
    tenant_id_override: Option<u64>,
) -> Result<u64, DdlError> {
    if !identity.is_superuser && !identity.roles.contains(&Role::TenantAdmin) {
        return Err(DdlError::new(
            "42501",
            "permission denied: requires superuser or tenant_admin",
        ));
    }

    let own_tenant_id = identity.tenant_id.as_u64();
    let tenant_id = tenant_id_override.unwrap_or(own_tenant_id);
    if tenant_id != own_tenant_id && !identity.is_superuser {
        return Err(DdlError::new(
            "42501",
            "permission denied: cross-tenant redaction administration requires superuser",
        ));
    }
    Ok(tenant_id)
}

/// Reject a policy whose target is an array.
///
/// A redaction policy is keyed on `(tenant, collection, field)` and is enforced
/// by the Control-Plane result-shaping hooks, which rewrite the decoded rows of
/// a collection read. Array cells reach a client through the `array_delivery`
/// fan-out instead, which carries no subscriber identity and therefore cannot
/// resolve the roles a policy is keyed on. Accepting a policy that names an
/// array attribute would persist a rule that is never applied — a silent
/// fail-open — so the DDL refuses it up front.
///
/// Arrays are registered per `(tenant, database, name)` while a redaction
/// policy carries no database, so the check is tenant-wide across databases:
/// a name that is an array anywhere in the tenant is refused.
pub(super) fn reject_array_collection(
    state: &SharedState,
    tenant_id: u64,
    collection: &str,
) -> Result<(), DdlError> {
    let is_array = {
        let registry = state
            .array_catalog
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        registry.all_entries().into_iter().any(|entry| {
            entry.array_id.tenant_id.as_u64() == tenant_id && entry.array_id.name == collection
        })
    };
    if is_array {
        return Err(DdlError::new(
            "0A000",
            format!(
                "'{collection}' is an array: column redaction does not cover array attributes, \
                 whose cells are delivered without a subscriber identity to resolve the policy \
                 role against. Refusing rather than persisting a policy that would never apply."
            ),
        ));
    }
    Ok(())
}

#[cfg(test)]
#[path = "scope_tests.rs"]
mod tests;
