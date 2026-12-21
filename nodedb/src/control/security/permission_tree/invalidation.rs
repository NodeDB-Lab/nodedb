// SPDX-License-Identifier: BUSL-1.1

//! CDC-driven cache invalidation for the permission tree.
//!
//! When rows in the permission table or resource hierarchy are mutated,
//! the in-memory cache must be updated to reflect the change. This module
//! provides functions to handle each kind of mutation.

use tracing::debug;

use super::cache::PermissionCache;
use super::scope::TreeScope;
use super::types::PermissionGrant;

/// Handle an INSERT/UPDATE on the permission grant table.
///
/// Upserts the grant into the cache. The grant's `resource_id` and `grantee`
/// determine the cache key; the `level` and `inherited` are the new values.
pub fn on_grant_upsert(cache: &mut PermissionCache, scope: TreeScope, grant: &PermissionGrant) {
    cache.put_grant(scope, grant);
    cache.bump_tenant_version(scope.tenant_id);
    debug!(
        tenant_id = scope.tenant_id,
        database_id = scope.database_id.as_u64(),
        resource_id = %grant.resource_id,
        grantee = %grant.grantee,
        level = %grant.level,
        "permission_tree: grant upserted"
    );
}

/// Handle a DELETE on the permission grant table.
///
/// Removes the grant from the cache. Downstream queries will fall back to
/// inherited permissions from ancestors.
pub fn on_grant_delete(
    cache: &mut PermissionCache,
    scope: TreeScope,
    resource_id: &str,
    grantee: &str,
) {
    cache.remove_grant(scope, resource_id, grantee);
    cache.bump_tenant_version(scope.tenant_id);
    debug!(
        tenant_id = scope.tenant_id,
        database_id = scope.database_id.as_u64(),
        resource_id,
        grantee,
        "permission_tree: grant deleted"
    );
}

/// Handle an INSERT/UPDATE of a resource hierarchy edge.
///
/// The resource `child_id` now has parent `parent_id`. Updates the parent map
/// and children map accordingly.
pub fn on_edge_upsert(
    cache: &mut PermissionCache,
    scope: TreeScope,
    child_id: &str,
    parent_id: &str,
) {
    // Remove old edge first (if child was previously under a different parent).
    cache.remove_edge(scope, child_id);
    cache.put_edge(scope, child_id, parent_id);
    cache.bump_tenant_version(scope.tenant_id);
    debug!(
        tenant_id = scope.tenant_id,
        database_id = scope.database_id.as_u64(),
        child_id,
        parent_id,
        "permission_tree: edge upserted"
    );
}

/// Handle a DELETE of a resource hierarchy edge.
///
/// The resource `child_id` is no longer under any parent (becomes a root or
/// is being deleted entirely).
pub fn on_edge_delete(cache: &mut PermissionCache, scope: TreeScope, child_id: &str) {
    cache.remove_edge(scope, child_id);
    cache.bump_tenant_version(scope.tenant_id);
    debug!(
        tenant_id = scope.tenant_id,
        database_id = scope.database_id.as_u64(),
        child_id,
        "permission_tree: edge deleted"
    );
}

/// Bulk reload all edges and grants for a scope.
///
/// Called on startup or when the cache is suspected to be stale.
/// Adds to the scope's existing state.
pub fn full_reload(
    cache: &mut PermissionCache,
    scope: TreeScope,
    edges: &[(String, String)],
    grants: &[PermissionGrant],
) {
    cache.load_edges(scope, edges);
    cache.load_grants(scope, grants);
    cache.bump_tenant_version(scope.tenant_id);
    debug!(
        tenant_id = scope.tenant_id,
        database_id = scope.database_id.as_u64(),
        edges = edges.len(),
        grants = grants.len(),
        "permission_tree: full reload complete"
    );
}

#[cfg(test)]
#[path = "invalidation_tests.rs"]
mod tests;
