// SPDX-License-Identifier: BUSL-1.1

//! Role rules at the DDL entry points: a user may hold only a built-in role
//! or a custom role defined in its tenant, and a custom role may be dropped
//! only while no user holds it and no role inherits from it.
//!
//! Each statement checks before it proposes. The metadata applier runs the
//! same rules at the entry's log position and skips an entry that breaks
//! them, on every node alike. A statement whose entry was skipped, because
//! a racing change committed first, learns it here after the apply and
//! reports the refusal instead of a success.
//!
//! Inside a transaction a statement sees the committed users and roles
//! overlaid with the role and user entries its transaction buffered, in
//! order: a role created earlier in the transaction can be assigned, and a
//! role a user created earlier in it holds cannot be dropped. COMMIT checks
//! the whole batch again before it applies anything.

use std::collections::HashMap;

use crate::control::catalog_entry::CatalogEntry;
use crate::control::security::catalog::{StoredUser, SystemCatalog};
use crate::control::security::identity::Role;
use crate::control::security::role_assignment::{self, RoleRefusal};
use crate::control::state::SharedState;
use crate::types::TenantId;

use super::super::result::DdlError;
use super::auth_support::{is_stored_superuser, is_superuser_role};

/// The DDL error for a role refusal, with PostgreSQL's SQLSTATE.
pub(super) fn refusal(refusal: RoleRefusal) -> DdlError {
    DdlError::new(refusal.sqlstate(), refusal.to_string())
}

/// Active user entry inside [`RoleView`].
struct RoleViewUser {
    roles: Vec<String>,
    is_superuser: bool,
}

/// Users and roles as the running statement sees them.
struct RoleView {
    /// Active users: name to held roles and superuser status.
    users: HashMap<String, RoleViewUser>,
    /// Custom roles: name to (tenant, parent, empty when none).
    roles: HashMap<String, (u64, String)>,
}

impl RoleView {
    /// The committed users and roles, overlaid with the entries this
    /// connection's open transaction buffered, in statement order.
    fn current(state: &SharedState) -> Self {
        let mut view = Self {
            users: state
                .credentials
                .list_user_details()
                .into_iter()
                .map(|user| {
                    let is_superuser =
                        user.is_superuser || user.roles.iter().any(is_superuser_role);
                    let roles = user.roles.iter().map(ToString::to_string).collect();
                    (
                        user.username,
                        RoleViewUser {
                            roles,
                            is_superuser,
                        },
                    )
                })
                .collect(),
            roles: state
                .roles
                .list_roles()
                .into_iter()
                .map(|role| {
                    let parent = role.parent.unwrap_or_default();
                    (role.name, (role.tenant_id.as_u64(), parent))
                })
                .collect(),
        };
        crate::control::server::shared::session::ddl_buffer::with_buffered(|buffered| {
            for item in buffered {
                view.overlay(&item.entry);
            }
        });
        view
    }

    /// The authoritative committed users and roles read directly from `catalog`,
    /// overlaid with any entries buffered by the open transaction.
    fn from_catalog(catalog: &SystemCatalog) -> crate::Result<Self> {
        let mut view = Self {
            users: catalog
                .load_all_users()?
                .into_iter()
                .filter(|user| user.is_active)
                .map(|user| {
                    let is_superuser = is_stored_superuser(&user);
                    (
                        user.username,
                        RoleViewUser {
                            roles: user.roles,
                            is_superuser,
                        },
                    )
                })
                .collect(),
            roles: catalog
                .load_all_roles()?
                .into_iter()
                .map(|role| (role.name, (role.tenant_id, role.parent)))
                .collect(),
        };
        crate::control::server::shared::session::ddl_buffer::with_buffered(|buffered| {
            for item in buffered {
                view.overlay(&item.entry);
            }
        });
        Ok(view)
    }

    fn overlay(&mut self, entry: &CatalogEntry) {
        match entry {
            CatalogEntry::PutUser(user) if user.is_active => {
                self.users.insert(
                    user.username.clone(),
                    RoleViewUser {
                        roles: user.roles.clone(),
                        is_superuser: is_stored_superuser(user),
                    },
                );
            }
            CatalogEntry::PutUser(user) => {
                self.users.remove(&user.username);
            }
            CatalogEntry::PutTenantWithAdmin { admin, .. } => {
                self.users.insert(
                    admin.username.clone(),
                    RoleViewUser {
                        roles: admin.roles.clone(),
                        is_superuser: is_stored_superuser(admin),
                    },
                );
            }
            CatalogEntry::DropUser { username } => {
                self.users.remove(username);
            }
            CatalogEntry::PutRole(role) => {
                self.roles
                    .insert(role.name.clone(), (role.tenant_id, role.parent.clone()));
            }
            CatalogEntry::DeleteRole { name } => {
                self.roles.remove(name);
            }
            // Every other entry leaves users and roles as they are.
            _ => {}
        }
    }
}

/// Refuse dropping, deactivating, or demoting `target_username` when no other
/// active superuser remains in the transaction-aware user view.
pub(super) fn ensure_another_active_superuser(
    state: &SharedState,
    target_username: &str,
    action: &str,
) -> Result<(), DdlError> {
    let view = RoleView::current(state);
    ensure_another_active_superuser_in_view(state, &view, target_username, action)
}

/// Authoritative variant of [`ensure_another_active_superuser`] backed directly
/// by `catalog` (for serialized DDL planning under the preparation lease).
pub(super) fn ensure_another_active_superuser_in(
    state: &SharedState,
    catalog: &SystemCatalog,
    target_username: &str,
    action: &str,
) -> crate::Result<Result<(), DdlError>> {
    let view = RoleView::from_catalog(catalog)?;
    Ok(ensure_another_active_superuser_in_view(
        state,
        &view,
        target_username,
        action,
    ))
}

fn ensure_another_active_superuser_in_view(
    state: &SharedState,
    view: &RoleView,
    target_username: &str,
    action: &str,
) -> Result<(), DdlError> {
    if !view
        .users
        .get(target_username)
        .is_some_and(|user| user.is_superuser)
    {
        return Ok(());
    }
    let other_active_superusers = view
        .users
        .iter()
        .filter(|(name, user)| user.is_superuser && name.as_str() != target_username)
        .count();
    if other_active_superusers == 0 {
        return Err(DdlError::new(
            "55006",
            format!("cannot {action} '{target_username}': it is the last active superuser"),
        ));
    }
    ensure_two_eligible_remain(state, view, target_username, action)
}

/// While two-person mode is on, refuse a change that leaves fewer than two
/// eligible superusers. A pending superuser does not count, and removing one
/// does not lower the count.
fn ensure_two_eligible_remain(
    state: &SharedState,
    view: &RoleView,
    target_username: &str,
    action: &str,
) -> Result<(), DdlError> {
    if !state.emergency.two_person_enrolled() {
        return Ok(());
    }
    let census = crate::control::security::emergency_latch::census(state);
    let superusers = || {
        view.users
            .iter()
            .filter(|(_, user)| user.is_superuser)
            .map(|(name, _)| name.as_str())
    };
    if let Some((_, eligible_after)) = census.two_person_shortfall(
        superusers().chain(std::iter::once(target_username)),
        superusers().filter(|name| *name != target_username),
    ) {
        return Err(DdlError::new(
            "55006",
            format!(
                "cannot {action} '{target_username}': two-person mode needs two eligible superusers and only {eligible_after} would remain"
            ),
        ));
    }
    Ok(())
}

/// Active user `username` as the running statement sees it: the committed
/// record, overlaid with the user entries its transaction buffered, in
/// order. A user created earlier in the transaction is visible; one dropped
/// earlier in it is not.
pub(super) fn visible_user(state: &SharedState, username: &str) -> Option<StoredUser> {
    let committed = state.credentials.stored_user(username);
    overlay_user(committed, username)
}

/// Authoritative variant of [`visible_user`] backed directly by `catalog`.
pub(super) fn visible_user_from_catalog(
    catalog: &SystemCatalog,
    username: &str,
) -> crate::Result<Option<StoredUser>> {
    let committed = catalog.get_user(username)?.filter(|user| user.is_active);
    Ok(overlay_user(committed, username))
}

fn overlay_user(committed: Option<StoredUser>, username: &str) -> Option<StoredUser> {
    crate::control::server::shared::session::ddl_buffer::with_buffered(|buffered| {
        let mut user = committed.clone();
        for item in buffered {
            match &item.entry {
                CatalogEntry::PutUser(stored) if stored.username == username => {
                    user = stored.is_active.then(|| (**stored).clone());
                }
                CatalogEntry::PutTenantWithAdmin { admin, .. } if admin.username == username => {
                    user = Some((**admin).clone());
                }
                CatalogEntry::DropUser { username: dropped } if dropped == username => {
                    user = None;
                }
                // Every other entry leaves this user as it is.
                _ => {}
            }
        }
        user
    })
    .unwrap_or(committed)
}

/// [`visible_user`], or the 42704 refusal a statement naming a missing user
/// reports.
pub(super) fn visible_user_or_missing(
    state: &SharedState,
    username: &str,
) -> Result<crate::control::security::catalog::StoredUser, DdlError> {
    visible_user(state, username)
        .ok_or_else(|| DdlError::new("42704", format!("user '{username}' not found")))
}

/// [`visible_user`], limited to the caller's tenant. A superuser sees every
/// tenant. A user of another tenant reads as missing, so the caller learns
/// nothing about it.
pub(super) fn visible_user_in(
    state: &SharedState,
    identity: &crate::control::security::identity::AuthenticatedIdentity,
    username: &str,
) -> Option<crate::control::security::catalog::StoredUser> {
    visible_user(state, username)
        .filter(|u| identity.is_superuser || u.tenant_id == identity.tenant_id.as_u64())
}

/// [`visible_user_in`], or the 42704 refusal a statement naming a missing
/// user reports.
pub(super) fn visible_user_in_or_missing(
    state: &SharedState,
    identity: &crate::control::security::identity::AuthenticatedIdentity,
    username: &str,
) -> Result<crate::control::security::catalog::StoredUser, DdlError> {
    visible_user_in(state, identity, username)
        .ok_or_else(|| DdlError::new("42704", format!("user '{username}' not found")))
}

/// True when custom role `name` is visible to the statement and belongs to
/// the caller's tenant. A superuser sees every tenant.
pub(super) fn role_in_caller_tenant(
    state: &SharedState,
    identity: &crate::control::security::identity::AuthenticatedIdentity,
    name: &str,
) -> bool {
    visible_roles(state)
        .get(name)
        .is_some_and(|r| identity.is_superuser || r.tenant_id == identity.tenant_id)
}

/// Every custom role the running statement sees, keyed by name: the
/// committed ones overlaid with those its transaction buffered.
pub(super) fn visible_roles(
    state: &SharedState,
) -> HashMap<String, crate::control::security::role::CustomRole> {
    roles_from_view(RoleView::current(state))
}

/// Authoritative variant of [`visible_roles`] backed directly by `catalog`.
pub(super) fn visible_roles_in(
    catalog: &SystemCatalog,
) -> crate::Result<HashMap<String, crate::control::security::role::CustomRole>> {
    Ok(roles_from_view(RoleView::from_catalog(catalog)?))
}

fn roles_from_view(view: RoleView) -> HashMap<String, crate::control::security::role::CustomRole> {
    view.roles
        .into_iter()
        .map(|(name, (tenant_id, parent))| {
            let role = crate::control::security::role::CustomRole {
                name: name.clone(),
                tenant_id: TenantId::new(tenant_id),
                parent: (!parent.is_empty()).then_some(parent),
                created_at: 0,
            };
            (name, role)
        })
        .collect()
}

/// Refuse any role in `roles` a user of `tenant_id` cannot hold.
pub(super) fn check_user_roles(
    state: &SharedState,
    roles: &[Role],
    tenant_id: TenantId,
) -> Result<(), DdlError> {
    let view = RoleView::current(state);
    role_assignment::check_assignable(roles, tenant_id.as_u64(), |name| {
        view.roles.get(name).map(|(tenant, _)| *tenant)
    })
    .map_err(refusal)
}

/// Authoritative variant of [`check_user_roles`] backed directly by `catalog`.
pub(super) fn check_user_roles_in(
    catalog: &SystemCatalog,
    roles: &[Role],
    tenant_id: TenantId,
) -> crate::Result<Result<(), DdlError>> {
    let view = RoleView::from_catalog(catalog)?;
    Ok(
        role_assignment::check_assignable(roles, tenant_id.as_u64(), |name| {
            view.roles.get(name).map(|(tenant, _)| *tenant)
        })
        .map_err(refusal),
    )
}

/// After a replicated user entry applied, confirm the user of `tenant_id`
/// holds exactly `roles`. The applier skips a user entry naming a role that
/// was dropped before the entry committed; that surfaces here as the role's
/// refusal. Any other mismatch is a concurrent change or a truncated entry,
/// which the client retries.
pub(super) fn confirm_user_roles(
    state: &SharedState,
    username: &str,
    roles: &[Role],
    tenant_id: TenantId,
) -> Result<(), DdlError> {
    let held = state.credentials.get_user(username).map(|user| user.roles);
    let held_exactly = held.as_ref().is_some_and(|held| {
        roles.iter().all(|role| held.contains(role)) && held.iter().all(|role| roles.contains(role))
    });
    if held_exactly {
        return Ok(());
    }
    check_user_roles(state, roles, tenant_id)?;
    Err(DdlError::new(
        "40001",
        format!(
            "transient: the entry for user '{username}' was superseded or truncated by a \
             leader change, retry"
        ),
    ))
}

/// Refuse to drop the custom role `name` while a user holds it or a role
/// inherits from it.
pub(super) fn check_role_droppable(state: &SharedState, name: &str) -> Result<(), DdlError> {
    let view = RoleView::current(state);
    role_assignment::check_droppable(
        name,
        view.users
            .iter()
            .map(|(user, entry)| (user.as_str(), entry.roles.as_slice())),
        view.roles
            .iter()
            .map(|(role, (_, parent))| (role.as_str(), parent.as_str())),
    )
    .map_err(refusal)
}

/// After a replicated role entry applied, confirm role `name` exists with
/// inheritance parent `parent`. The applier skips a role entry whose parent
/// was dropped before the entry committed; that surfaces here as the
/// parent's refusal.
pub(super) fn confirm_role(
    state: &SharedState,
    name: &str,
    parent: Option<&str>,
) -> Result<(), DdlError> {
    let installed = state
        .roles
        .get_role(name)
        .is_some_and(|role| role.parent.as_deref() == parent);
    if installed {
        return Ok(());
    }
    if let Some(parent) = parent
        && !role_assignment::is_builtin_role_name(parent)
        && state.roles.get_role(parent).is_none()
    {
        return Err(refusal(RoleRefusal::Undefined {
            name: parent.to_string(),
        }));
    }
    Err(DdlError::new(
        "40001",
        format!("transient: the entry for role '{name}' was superseded or truncated, retry"),
    ))
}

/// Whether the catalog holds a record of `tenant_id`.
pub(super) fn tenant_recorded(catalog: &SystemCatalog, tenant_id: TenantId) -> crate::Result<bool> {
    Ok(catalog
        .load_all_tenants()?
        .iter()
        .any(|t| t.tenant_id == tenant_id.as_u64()))
}

/// Refuse a principal for a tenant that was dropped after the statement
/// started. `recorded` is [`tenant_recorded`] read before the DDL lock. A
/// tenant that never had a record stays usable.
pub(super) fn refuse_dropped_tenant(
    catalog: &SystemCatalog,
    tenant_id: TenantId,
    recorded: bool,
) -> crate::Result<Result<(), DdlError>> {
    if recorded && !tenant_recorded(catalog, tenant_id)? {
        return Ok(Err(DdlError::new(
            "42704",
            format!("tenant {tenant_id} does not exist"),
        )));
    }
    Ok(Ok(()))
}
