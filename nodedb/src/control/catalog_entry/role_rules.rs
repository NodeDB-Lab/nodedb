// SPDX-License-Identifier: BUSL-1.1

//! Role rules over a batch of catalog entries, in order.
//!
//! A transaction buffers its DDL and applies it at COMMIT. One statement can
//! break a role rule for another in the same batch: `DROP ROLE r` after
//! `CREATE USER u ROLE r`, for example. Each statement's own check saw only
//! the state before the batch. This check replays the batch's role and user
//! entries over the committed catalog, in order, and refuses the whole batch
//! before anything is written, so a COMMIT never applies part of a batch.

use std::collections::HashMap;

use crate::control::security::catalog::{StoredRole, StoredUser, SystemCatalog};
use crate::control::security::emergency_latch::Census;
use crate::control::security::role_assignment::{self, RoleRefusal};

use super::entry::CatalogEntry;

fn is_active_superuser(user: &StoredUser) -> bool {
    user.is_active
        && (user.is_superuser
            || user
                .roles
                .iter()
                .any(|role| role.eq_ignore_ascii_case("superuser")))
}

fn ensure_other_active_superuser(
    users: &HashMap<String, StoredUser>,
    target_username: &str,
) -> crate::Result<()> {
    if !users.get(target_username).is_some_and(is_active_superuser) {
        return Ok(());
    }
    let others = users
        .values()
        .filter(|user| is_active_superuser(user) && user.username != target_username)
        .count();
    if others == 0 {
        return Err(crate::Error::ObjectNotInPrerequisiteState {
            object: target_username.to_string(),
            detail: format!(
                "cannot remove or demote '{target_username}': it is the last active superuser"
            ),
        });
    }
    Ok(())
}

/// Check every role and user entry of `entries` against the committed
/// catalog and the entries before it.
pub fn check_batch<'a>(
    entries: impl IntoIterator<Item = &'a CatalogEntry>,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    let mut users: HashMap<String, StoredUser> = catalog
        .load_all_users()?
        .into_iter()
        .map(|user| (user.username.clone(), user))
        .collect();
    let mut roles: HashMap<String, StoredRole> = catalog
        .load_all_roles()?
        .into_iter()
        .map(|role| (role.name.clone(), role))
        .collect();
    for entry in entries {
        match entry {
            CatalogEntry::PutUser(user) => {
                if user.is_active {
                    let defined: Vec<StoredRole> = roles.values().cloned().collect();
                    role_assignment::check_stored_user(user, &defined)?;
                }
                if !is_active_superuser(user) {
                    ensure_other_active_superuser(&users, &user.username)?;
                }
                users.insert(user.username.clone(), (**user).clone());
            }
            CatalogEntry::PutTenantWithAdmin { admin, .. } => {
                users.insert(admin.username.clone(), (**admin).clone());
            }
            CatalogEntry::DropUser { username } => {
                ensure_other_active_superuser(&users, username)?;
                users.remove(username);
            }
            CatalogEntry::PutRole(role) => {
                let parent = role.parent.as_str();
                if !parent.is_empty()
                    && !role_assignment::is_builtin_role_name(parent)
                    && !roles.contains_key(parent)
                {
                    return Err(RoleRefusal::Undefined {
                        name: parent.to_string(),
                    }
                    .into());
                }
                roles.insert(role.name.clone(), (**role).clone());
            }
            CatalogEntry::DeleteRole { name } => {
                let held: Vec<StoredUser> = users.values().cloned().collect();
                let defined: Vec<StoredRole> = roles.values().cloned().collect();
                role_assignment::check_stored_drop(name, &held, &defined)?;
                roles.remove(name);
            }
            // Every other entry leaves users and roles as they are.
            _ => {}
        }
    }
    Ok(())
}

/// While two-person mode is on, refuse a batch whose user entries remove or
/// demote an eligible superuser and leave fewer than two eligible ones.
/// `census` is the census of this node, or `None` while the mode is off.
pub fn check_two_person_batch<'a>(
    entries: impl IntoIterator<Item = &'a CatalogEntry>,
    catalog: &SystemCatalog,
    census: Option<&Census>,
) -> crate::Result<()> {
    let Some(census) = census else {
        return Ok(());
    };
    let committed: HashMap<String, StoredUser> = catalog
        .load_all_users()?
        .into_iter()
        .map(|user| (user.username.clone(), user))
        .collect();
    let mut users = committed.clone();
    for entry in entries {
        match entry {
            CatalogEntry::PutUser(user) => {
                users.insert(user.username.clone(), (**user).clone());
            }
            CatalogEntry::PutTenantWithAdmin { admin, .. } => {
                users.insert(admin.username.clone(), (**admin).clone());
            }
            CatalogEntry::DropUser { username } => {
                users.remove(username);
            }
            // Every other entry leaves users as they are.
            _ => {}
        }
    }
    let superusers = |users: &HashMap<String, StoredUser>| -> Vec<String> {
        users
            .values()
            .filter(|user| is_active_superuser(user))
            .map(|user| user.username.clone())
            .collect()
    };
    let (before, after) = (superusers(&committed), superusers(&users));
    match census.two_person_shortfall(
        before.iter().map(String::as_str),
        after.iter().map(String::as_str),
    ) {
        Some((removed, remaining)) => Err(crate::Error::ObjectNotInPrerequisiteState {
            object: removed.clone(),
            detail: format!(
                "cannot remove or demote '{removed}': two-person mode needs two eligible \
                 superusers and only {remaining} would remain; keep two eligible superusers \
                 in the transaction, or promote one and wait out its cooling period first"
            ),
        }),
        None => Ok(()),
    }
}

#[cfg(test)]
#[path = "role_rules_tests.rs"]
mod tests;
