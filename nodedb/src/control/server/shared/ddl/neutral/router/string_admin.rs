// SPDX-License-Identifier: BUSL-1.1

//! String-recognized admin DDL arms: user/role, service accounts, auth-admin
//! (API keys, auth keys, auth users, blacklist), tenants, emergency DDL, and
//! system settings.

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::super::result::{DdlError, DdlResult};
use super::super::apikey;
use super::super::auth_key;
use super::super::auth_user;
use super::super::blacklist;
use super::super::emergency_ddl;
use super::super::emergency_recovery;
use super::super::emergency_status;
use super::super::role;
use super::super::service_account;
use super::super::system_ddl;
use super::super::tenant;
use super::super::user;
use super::read_only::read_only_ddl_error;

#[derive(Clone, Copy)]
enum Arm {
    DropUser,
    CreateRole,
    DropRole,
    CreateServiceAccount,
    DropServiceAccount,
    AlterServiceAccount,
    CreateApiKey,
    RevokeApiKey,
    ListApiKeys,
    ShowApiKeys,
    CreateAuthKey,
    RotateAuthKey,
    ListAuthKeys,
    AlterAuthUser,
    PurgeAuthUsers,
    ShowAuthUsers,
    Blacklist,
    Unblacklist,
    ShowBlacklist,
    CreateTenant,
    AlterTenant,
    DropTenant,
    PurgeTenant,
    EmergencyLockdown,
    EmergencyUnlock,
    EmergencySetRecoveryKey,
    ShowEmergency,
    BulkBlacklist,
    AlterSystem,
}

fn classify(sql: &str, upper: &str) -> Option<Arm> {
    if upper.starts_with("DROP USER ") {
        return Some(Arm::DropUser);
    }
    if upper.starts_with("CREATE ROLE ") {
        return Some(Arm::CreateRole);
    }
    if upper.starts_with("DROP ROLE ") {
        return Some(Arm::DropRole);
    }
    if upper.starts_with("CREATE SERVICE ACCOUNT ") {
        return Some(Arm::CreateServiceAccount);
    }
    if upper.starts_with("DROP SERVICE ACCOUNT ") {
        return Some(Arm::DropServiceAccount);
    }
    if upper.starts_with("ALTER SERVICE ACCOUNT ") {
        return Some(Arm::AlterServiceAccount);
    }
    if upper.starts_with("CREATE API KEY ") {
        return Some(Arm::CreateApiKey);
    }
    if upper.starts_with("REVOKE API KEY ") {
        return Some(Arm::RevokeApiKey);
    }
    if upper.starts_with("LIST API KEYS") {
        return Some(Arm::ListApiKeys);
    }
    if upper.starts_with("SHOW API KEYS") {
        return Some(Arm::ShowApiKeys);
    }
    if upper.starts_with("CREATE AUTH KEY ") {
        return Some(Arm::CreateAuthKey);
    }
    if upper.starts_with("ROTATE AUTH KEY ") {
        return Some(Arm::RotateAuthKey);
    }
    if upper.starts_with("LIST AUTH KEYS") {
        return Some(Arm::ListAuthKeys);
    }
    if upper.starts_with("DEACTIVATE AUTH USER ") || upper.starts_with("ALTER AUTH USER ") {
        return Some(Arm::AlterAuthUser);
    }
    if upper.starts_with("PURGE AUTH USERS ") {
        return Some(Arm::PurgeAuthUsers);
    }
    if upper.starts_with("SHOW AUTH USERS") {
        return Some(Arm::ShowAuthUsers);
    }
    if upper.starts_with("BLACKLIST ") {
        return Some(Arm::Blacklist);
    }
    if upper.starts_with("UNBLACKLIST ") {
        return Some(Arm::Unblacklist);
    }
    if upper.starts_with("SHOW BLACKLIST") {
        return Some(Arm::ShowBlacklist);
    }
    if upper.starts_with("CREATE TENANT ") {
        return Some(Arm::CreateTenant);
    }
    if upper.starts_with("ALTER TENANT ") && !is_alter_tenant_in_database(sql) {
        return Some(Arm::AlterTenant);
    }
    if upper.starts_with("DROP TENANT ") {
        return Some(Arm::DropTenant);
    }
    if upper.starts_with("PURGE TENANT ") {
        return Some(Arm::PurgeTenant);
    }
    if upper.starts_with("EMERGENCY LOCKDOWN") {
        return Some(Arm::EmergencyLockdown);
    }
    if words_are(upper, &["EMERGENCY", "SET", "RECOVERY", "KEY"]) {
        return Some(Arm::EmergencySetRecoveryKey);
    }
    if upper.starts_with("EMERGENCY UNLOCK") {
        return Some(Arm::EmergencyUnlock);
    }
    if words_are(upper, &["SHOW", "EMERGENCY"]) {
        return Some(Arm::ShowEmergency);
    }
    if upper.starts_with("BLACKLIST AUTH USERS WHERE") {
        return Some(Arm::BulkBlacklist);
    }
    if upper.starts_with("ALTER SYSTEM ") {
        return Some(Arm::AlterSystem);
    }
    None
}

/// Whether `upper` holds exactly the keywords `expected`, whatever whitespace
/// separates them.
fn words_are(upper: &str, expected: &[&str]) -> bool {
    upper.split_whitespace().eq(expected.iter().copied())
}

fn is_alter_tenant_in_database(sql: &str) -> bool {
    let parts: Vec<&str> = sql.split_whitespace().collect();
    parts.len() >= 8
        && parts[3].eq_ignore_ascii_case("IN")
        && parts[4].eq_ignore_ascii_case("DATABASE")
}

fn read_only_command(arm: Arm) -> Option<&'static str> {
    match arm {
        Arm::DropUser => Some("DROP USER"),
        Arm::CreateRole => Some("CREATE ROLE"),
        Arm::DropRole => Some("DROP ROLE"),
        Arm::CreateServiceAccount => Some("CREATE SERVICE ACCOUNT"),
        Arm::DropServiceAccount => Some("DROP SERVICE ACCOUNT"),
        Arm::AlterServiceAccount => Some("ALTER SERVICE ACCOUNT"),
        Arm::CreateApiKey => Some("CREATE API KEY"),
        Arm::RevokeApiKey => Some("REVOKE API KEY"),
        Arm::CreateAuthKey => Some("CREATE AUTH KEY"),
        Arm::RotateAuthKey => Some("ROTATE AUTH KEY"),
        Arm::AlterAuthUser => Some("ALTER AUTH USER"),
        Arm::PurgeAuthUsers => Some("PURGE AUTH USERS"),
        Arm::Blacklist | Arm::BulkBlacklist => Some("BLACKLIST"),
        Arm::Unblacklist => Some("UNBLACKLIST"),
        Arm::CreateTenant => Some("CREATE TENANT"),
        Arm::AlterTenant => Some("ALTER TENANT"),
        Arm::DropTenant => Some("DROP TENANT"),
        Arm::PurgeTenant => Some("PURGE TENANT"),
        Arm::EmergencyLockdown => Some("EMERGENCY LOCKDOWN"),
        Arm::EmergencyUnlock => Some("EMERGENCY UNLOCK"),
        Arm::EmergencySetRecoveryKey => Some("EMERGENCY SET RECOVERY KEY"),
        Arm::AlterSystem => Some("ALTER SYSTEM"),
        Arm::ListApiKeys
        | Arm::ShowApiKeys
        | Arm::ListAuthKeys
        | Arm::ShowAuthUsers
        | Arm::ShowEmergency
        | Arm::ShowBlacklist => None,
    }
}

pub(super) fn recognizes(sql: &str, upper: &str) -> bool {
    classify(sql, upper).is_some()
}

pub(super) async fn try_string(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    sql: &str,
    upper: &str,
    database_id: DatabaseId,
    read_only: bool,
) -> Option<Result<Vec<DdlResult>, DdlError>> {
    let arm = classify(sql, upper)?;
    if read_only && let Some(cmd) = read_only_command(arm) {
        return Some(Err(read_only_ddl_error(cmd)));
    }
    let parts: Vec<&str> = sql.split_whitespace().collect();
    Some(match arm {
        Arm::DropUser => user::drop_user(state, identity, &parts).await,
        Arm::CreateRole => role::create_role(state, identity, &parts).await,
        Arm::DropRole => role::drop_role(state, identity, &parts).await,
        Arm::CreateServiceAccount => {
            service_account::create_service_account(state, identity, &parts).await
        }
        Arm::DropServiceAccount => {
            service_account::drop_service_account(state, identity, &parts).await
        }
        Arm::AlterServiceAccount => {
            service_account::alter_service_account_set_databases(state, identity, &parts).await
        }
        Arm::CreateApiKey => apikey::create_api_key(state, identity, &parts).await,
        Arm::RevokeApiKey => apikey::revoke_api_key(state, identity, &parts).await,
        Arm::ListApiKeys | Arm::ShowApiKeys => apikey::list_api_keys(state, identity, &parts),
        Arm::CreateAuthKey => auth_key::create_auth_key(state, identity, &parts),
        Arm::RotateAuthKey => auth_key::rotate_auth_key(state, identity, &parts),
        Arm::ListAuthKeys => auth_key::list_auth_keys(state, identity, &parts),
        Arm::AlterAuthUser => auth_user::handle_auth_user(state, identity, &parts).await,
        Arm::PurgeAuthUsers => auth_user::purge_auth_users(state, identity, &parts).await,
        Arm::ShowAuthUsers => auth_user::show_auth_users(state, identity, &parts),
        Arm::Blacklist => blacklist::handle_blacklist(state, identity, &parts).await,
        Arm::Unblacklist => blacklist::handle_unblacklist(state, identity, &parts).await,
        Arm::ShowBlacklist => blacklist::show_blacklist(state, identity, &parts),
        Arm::CreateTenant => tenant::create_tenant(state, identity, &parts).await,
        Arm::AlterTenant => tenant::alter_tenant(state, identity, database_id, &parts).await,
        Arm::DropTenant => tenant::drop_tenant(state, identity, &parts).await,
        Arm::PurgeTenant => tenant::purge_tenant(state, identity, database_id, &parts).await,
        Arm::EmergencyLockdown => {
            Box::pin(emergency_ddl::emergency_lockdown(state, identity, &parts)).await
        }
        Arm::EmergencyUnlock => {
            Box::pin(emergency_ddl::emergency_unlock(state, identity, &parts)).await
        }
        Arm::EmergencySetRecoveryKey => {
            Box::pin(emergency_recovery::set_recovery_key(state, identity)).await
        }
        Arm::ShowEmergency => emergency_status::show_emergency(state, identity),
        Arm::BulkBlacklist => emergency_ddl::bulk_blacklist(state, identity, &parts).await,
        Arm::AlterSystem => system_ddl::alter_system(state, identity, &parts),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_exact_statement_matches_with_any_whitespace() {
        for sql in ["SHOW  EMERGENCY", "SHOW\tEMERGENCY", " SHOW EMERGENCY "] {
            assert!(
                matches!(classify(sql, sql), Some(Arm::ShowEmergency)),
                "{sql:?}"
            );
        }
        let set = "EMERGENCY  SET RECOVERY\nKEY";
        assert!(matches!(
            classify(set, set),
            Some(Arm::EmergencySetRecoveryKey)
        ));
        let longer = "SHOW EMERGENCY NOW";
        assert!(!matches!(
            classify(longer, longer),
            Some(Arm::ShowEmergency)
        ));
    }
}
