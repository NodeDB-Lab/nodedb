// SPDX-License-Identifier: BUSL-1.1

//! Custom role management with inheritance.
//!
//! Built-in roles (Superuser, TenantAdmin, ReadWrite, ReadOnly, Monitor) are
//! defined in `identity.rs`. This module manages user-defined custom roles
//! with optional single-parent inheritance.

use parking_lot::RwLock;
use std::collections::HashMap;

use crate::types::TenantId;

use super::catalog::{StoredRole, SystemCatalog};
use super::identity::Role;

/// Maximum allowed depth of a custom role inheritance chain (self + ancestors).
///
/// A chain of depth 8 means the role itself plus up to 7 ancestors. Any
/// attempt to create a role or assign a parent that would produce a chain
/// longer than this is rejected at catalog-write time with
/// [`crate::Error::RoleInheritanceDepthExceeded`].
pub const MAX_ROLE_INHERITANCE_DEPTH: usize = 8;

/// In-memory custom role record.
#[derive(Debug, Clone)]
pub struct CustomRole {
    pub name: String,
    pub tenant_id: TenantId,
    /// Parent role for inheritance. None = standalone.
    pub parent: Option<String>,
    pub created_at: u64,
}

/// Custom role store with in-memory cache and redb persistence.
pub struct RoleStore {
    roles: RwLock<HashMap<String, CustomRole>>,
}

impl Default for RoleStore {
    fn default() -> Self {
        Self::new()
    }
}

impl RoleStore {
    pub fn new() -> Self {
        Self {
            roles: RwLock::new(HashMap::new()),
        }
    }

    pub fn load_from(&self, catalog: &SystemCatalog) -> crate::Result<()> {
        let stored = catalog.load_all_roles()?;
        let mut roles = self.roles.write();
        for s in stored {
            let role = CustomRole {
                name: s.name.clone(),
                tenant_id: TenantId::new(s.tenant_id),
                parent: if s.parent.is_empty() {
                    None
                } else {
                    Some(s.parent)
                },
                created_at: s.created_at,
            };
            roles.insert(role.name.clone(), role);
        }
        if !roles.is_empty() {
            tracing::info!(count = roles.len(), "loaded custom roles from catalog");
        }
        Ok(())
    }

    /// Clear the in-memory role map and re-run `load_from`.
    /// Used by the catalog recovery sanity checker to repair
    /// a divergent registry. Callers keep their existing
    /// `&RoleStore` reference.
    pub(crate) fn clear_and_reload(&self, catalog: &SystemCatalog) -> crate::Result<()> {
        {
            let mut roles = self.roles.write();
            roles.clear();
        }
        self.load_from(catalog)
    }

    // ── Cluster replication hooks ──────────────────────────────
    //
    // Symmetric partners to `CredentialStore::install_replicated_user`:
    // the production metadata applier calls these on every node
    // after writing / removing a `StoredRole` via
    // `CatalogEntry::PutRole` / `DeleteRole`.

    /// Install a replicated `StoredRole` into the in-memory cache.
    /// Never touches the catalog — the applier handles redb
    /// separately via `SystemCatalog::put_role`. Upsert semantics.
    pub fn install_replicated_role(&self, stored: &StoredRole) {
        let custom = CustomRole {
            name: stored.name.clone(),
            tenant_id: TenantId::new(stored.tenant_id),
            parent: if stored.parent.is_empty() {
                None
            } else {
                Some(stored.parent.clone())
            },
            created_at: stored.created_at,
        };
        let mut roles = self.roles.write();
        roles.insert(stored.name.clone(), custom);
    }

    /// Remove a replicated role from the in-memory cache.
    pub fn install_replicated_drop_role(&self, name: &str) {
        let mut roles = self.roles.write();
        roles.remove(name);
    }

    /// Build a `StoredRole` ready for replication via
    /// `CatalogEntry::PutRole`, without writing to redb or the
    /// in-memory cache. Performs the same validation
    /// `create_role` does (built-in name rejection, duplicate
    /// check, parent existence).
    pub fn prepare_role(
        &self,
        name: &str,
        tenant_id: TenantId,
        parent: Option<&str>,
    ) -> crate::Result<StoredRole> {
        prepare_role_against(name, tenant_id, parent, &self.roles.read())
    }

    /// Create a custom role. Returns error if it already exists or would create a cycle.
    pub fn create_role(
        &self,
        name: &str,
        tenant_id: TenantId,
        parent: Option<&str>,
        catalog: Option<&SystemCatalog>,
    ) -> crate::Result<()> {
        // Reject built-in role names.
        if is_builtin(name) {
            return Err(crate::Error::BadRequest {
                detail: format!("'{name}' is a built-in role and cannot be created"),
            });
        }

        let mut roles = self.roles.write();

        if roles.contains_key(name) {
            return Err(crate::Error::BadRequest {
                detail: format!("role '{name}' already exists"),
            });
        }

        // Validate parent exists (built-in or custom) and enforce depth/cycle rules.
        if let Some(parent_name) = parent {
            validate_parent(name, parent_name, &roles)?;
        }

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();

        let role = CustomRole {
            name: name.to_string(),
            tenant_id,
            parent: parent.map(|s| s.to_string()),
            created_at: now,
        };

        if let Some(catalog) = catalog {
            catalog.put_role(&StoredRole {
                name: name.to_string(),
                tenant_id: tenant_id.as_u64(),
                parent: parent.unwrap_or("").to_string(),
                created_at: now,
            })?;
        }

        roles.insert(name.to_string(), role);
        Ok(())
    }

    /// Drop a custom role.
    pub fn drop_role(&self, name: &str, catalog: Option<&SystemCatalog>) -> crate::Result<bool> {
        if is_builtin(name) {
            return Err(crate::Error::BadRequest {
                detail: format!("cannot drop built-in role '{name}'"),
            });
        }

        let mut roles = self.roles.write();

        // Check no other role inherits from this one.
        let mut children: Vec<String> = roles
            .values()
            .filter(|r| r.parent.as_deref() == Some(name))
            .map(|r| r.name.clone())
            .collect();
        if !children.is_empty() {
            children.sort();
            return Err(crate::Error::RoleInUse {
                role: name.to_string(),
                dependents: super::role_assignment::RoleDependents::ChildRoles(children),
            });
        }

        if roles.remove(name).is_some() {
            if let Some(catalog) = catalog {
                catalog.delete_permissions_for_grantee(name)?;
                catalog.delete_role(name)?;
            }
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Resolve the full permission chain for a role, following inheritance.
    ///
    /// Returns a list of role names from the given role up through its
    /// ancestors, capped at `MAX_ROLE_INHERITANCE_DEPTH` entries (self +
    /// ancestors). The catalog enforces no cycles and no chains deeper than
    /// `MAX_ROLE_INHERITANCE_DEPTH` at write time, so this walk is O(depth)
    /// with no HashSet needed. If the stored chain somehow violates the
    /// invariant (e.g. data written before the cap was introduced), the walk
    /// returns an error rather than truncating silently.
    pub fn resolve_inheritance(&self, role: &Role) -> crate::Result<Vec<Role>> {
        let mut chain = vec![role.clone()];

        if let Role::Custom(name) = role {
            let roles = self.roles.read();

            let mut current = name.as_str();

            loop {
                if chain.len() > MAX_ROLE_INHERITANCE_DEPTH {
                    return Err(crate::Error::RoleInheritanceDepthExceeded {
                        depth: chain.len(),
                        limit: MAX_ROLE_INHERITANCE_DEPTH,
                    });
                }
                // Built-in roles have no further parents.
                if is_builtin(current) {
                    break;
                }
                match roles.get(current) {
                    Some(custom) => match &custom.parent {
                        Some(parent_name) => {
                            // Role::from_str is infallible (Err = Infallible);
                            // matching on the uninhabited error proves it at
                            // compile time without an unwrap.
                            let parent_role: Role = match parent_name.parse() {
                                Ok(r) => r,
                                Err(e) => match e {},
                            };
                            chain.push(parent_role);
                            current = parent_name.as_str();
                        }
                        None => break,
                    },
                    None => break,
                }
            }
        }

        Ok(chain)
    }

    /// Check that adopting `parent` as `role_name`'s inheritance parent would
    /// not create a cycle or exceed [`MAX_ROLE_INHERITANCE_DEPTH`].
    ///
    /// Used by `ALTER ROLE ... SET INHERIT` and the role-to-role form of
    /// `GRANT` so that re-parenting an existing role enforces the same
    /// chain invariant `create_role` enforces at creation. The parent's
    /// existence is the caller's responsibility.
    pub fn check_inheritance_cycle(&self, role_name: &str, parent: &str) -> crate::Result<()> {
        let roles = self.roles.read();
        check_inheritance_chain(role_name, parent, &roles)
    }

    /// Look up a custom role by name. Returns None if not found.
    pub fn get_role(&self, name: &str) -> Option<CustomRole> {
        let roles = self.roles.read();
        roles.get(name).cloned()
    }

    /// List all custom roles.
    pub fn list_roles(&self) -> Vec<CustomRole> {
        let roles = self.roles.read();
        roles.values().cloned().collect()
    }
}

/// Build a `StoredRole` ready for replication via `CatalogEntry::PutRole`,
/// validated against `roles`: the custom roles the creating statement sees.
/// Inside a transaction those include the roles it created earlier. Rejects a
/// built-in name, a duplicate, an undefined parent, and a parent that would
/// close a cycle or exceed [`MAX_ROLE_INHERITANCE_DEPTH`].
pub fn prepare_role_against(
    name: &str,
    tenant_id: TenantId,
    parent: Option<&str>,
    roles: &HashMap<String, CustomRole>,
) -> crate::Result<StoredRole> {
    if is_builtin(name) {
        return Err(crate::Error::BadRequest {
            detail: format!("'{name}' is a built-in role and cannot be created"),
        });
    }
    if roles.contains_key(name) {
        return Err(crate::Error::BadRequest {
            detail: format!("role '{name}' already exists"),
        });
    }
    if let Some(parent_name) = parent {
        validate_parent(name, parent_name, roles)?;
    }
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    Ok(StoredRole {
        name: name.to_string(),
        tenant_id: tenant_id.as_u64(),
        parent: parent.unwrap_or("").to_string(),
        created_at: now,
    })
}

/// [`RoleStore::check_inheritance_cycle`] against `roles`, the custom roles
/// the altering statement sees.
pub fn check_inheritance_cycle_against(
    role_name: &str,
    parent: &str,
    roles: &HashMap<String, CustomRole>,
) -> crate::Result<()> {
    check_inheritance_chain(role_name, parent, roles)
}

/// Walk the inheritance chain starting from `start_name` upward through the
/// given `roles` map. Returns the chain length (number of hops including
/// `start_name` itself). If the chain is a cycle or exceeds
/// `MAX_ROLE_INHERITANCE_DEPTH`, returns the corresponding error.
///
/// This is the single authoritative write-time check — both `create_role` and
/// `prepare_role` call it so the guarantee holds for every catalog mutation path.
fn check_inheritance_chain(
    proposed_child: &str,
    proposed_parent: &str,
    roles: &HashMap<String, CustomRole>,
) -> crate::Result<()> {
    // Walk upward from the proposed parent. If we encounter `proposed_child`
    // we have a cycle. If we exceed MAX_ROLE_INHERITANCE_DEPTH hops we stop.
    let mut current = proposed_parent;
    // depth counts the total chain: proposed_child (1) + proposed_parent (2) + ancestors.
    let mut depth: usize = 2;

    loop {
        if current == proposed_child {
            return Err(crate::Error::RoleInheritanceCycle {
                child: proposed_child.to_string(),
                parent: proposed_parent.to_string(),
            });
        }
        if depth > MAX_ROLE_INHERITANCE_DEPTH {
            return Err(crate::Error::RoleInheritanceDepthExceeded {
                depth,
                limit: MAX_ROLE_INHERITANCE_DEPTH,
            });
        }
        // Built-in roles have no further parents; chain ends here.
        if is_builtin(current) {
            break;
        }
        match roles.get(current) {
            Some(role) => match &role.parent {
                Some(parent_name) => {
                    current = parent_name.as_str();
                    depth += 1;
                }
                None => break,
            },
            None => break,
        }
    }
    Ok(())
}

/// Validate that `parent_name` refers to an existing role (built-in or
/// custom) and that adopting it as `child_name`'s parent does not create a
/// cycle or exceed `MAX_ROLE_INHERITANCE_DEPTH`. Shared by `prepare_role`
/// and `create_role` so both catalog mutation paths enforce the same rules.
fn validate_parent(
    child_name: &str,
    parent_name: &str,
    roles: &HashMap<String, CustomRole>,
) -> crate::Result<()> {
    if !is_builtin(parent_name) && !roles.contains_key(parent_name) {
        return Err(crate::Error::BadRequest {
            detail: format!("parent role '{parent_name}' does not exist"),
        });
    }
    check_inheritance_chain(child_name, parent_name, roles)
}

/// Every name the role parser maps to a built-in role, so a custom role can
/// never shadow one: `cluster_admin` and the `database_*:{id}` forms as well
/// as the five tenant roles.
fn is_builtin(name: &str) -> bool {
    super::role_assignment::is_builtin_role_name(name)
}

#[cfg(test)]
#[path = "role_tests.rs"]
mod tests;
