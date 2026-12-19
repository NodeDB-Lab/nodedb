// SPDX-License-Identifier: BUSL-1.1

//! String-recognized introspection DDL arms: admin inspection & audit,
//! impersonation, session management, observability, permission/scope explain,
//! usage metering, organizations, scopes, and collection introspection.

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::super::result::{DdlError, DdlResult};
use super::super::collection;
use super::super::explain_ddl;
use super::super::impersonation;
use super::super::inspect;
use super::super::inspect_audit;
use super::super::metering_ddl;
use super::super::observability;
use super::super::org_ddl;
use super::super::push;
use super::super::quota_ddl;
use super::super::scope_ddl;
use super::super::scope_query_ddl;
use super::super::session_admin;
use super::read_only::{introspection_prefix_write, read_only_ddl_error};

/// Rows `SHOW TRIGGER DLQ` returns without an explicit LIMIT.
const DEFAULT_DLQ_LIMIT: usize = 100;

#[derive(Clone, Copy)]
enum Arm {
    AuditLogTruncation,
    ShowUsers,
    ShowTenants,
    ShowRoles,
    ShowSession,
    ExportAudit,
    ShowAuditInDatabase,
    ShowAuditWhere,
    ShowAuditLog,
    ShowTriggerDlq,
    RequeueTriggerDlq,
    CreatePushProvider,
    DropPushProvider,
    ShowPushProviders,
    ShowPushDevices,
    ShowPushDeliveries,
    TestPush,
    RequeuePushDlq,
    ShowGrants,
    Impersonate,
    StopImpersonation,
    Delegate,
    RevokeDelegation,
    ShowDelegations,
    ShowSessions,
    KillSession,
    KillUserSessions,
    VerifyAuditChain,
    ShowServerStats,
    ShowStats,
    ShowMetrics,
    ShowMemory,
    ExplainPermission,
    ExplainScope,
    AssertVisible,
    DefineMeteringDimension,
    ShowUsageForTenant,
    ExportUsage,
    ShowUsage,
    ShowQuota,
    DefineQuota,
    DropQuota,
    ShowQuotas,
    OrgDdl,
    ShowOrgs,
    ShowOrgMembers,
    DefineScope,
    DropScope,
    GrantScope,
    RevokeScope,
    AlterScope,
    ShowMyScopes,
    ShowScopesFor,
    RenewScope,
    ShowScopeGrants,
    ShowScope,
    DescribeCollection,
    UndropCollection,
    ShowCollections,
    ShowIndexes,
    DropIndex,
}

fn classify(sql: &str, upper: &str, database_id: DatabaseId) -> Option<Arm> {
    if super::route_tokens::is_audit_log_truncation(sql) {
        return Some(Arm::AuditLogTruncation);
    }
    if upper.starts_with("SHOW USERS") {
        return Some(Arm::ShowUsers);
    }
    if upper == "SHOW TENANTS" {
        return Some(Arm::ShowTenants);
    }
    if upper == "SHOW ROLES" || upper.starts_with("SHOW ROLES ") {
        return Some(Arm::ShowRoles);
    }
    if upper.starts_with("SHOW SESSION") && !session_admin::matches_show_sessions(upper) {
        return Some(Arm::ShowSession);
    }
    if upper.starts_with("EXPORT AUDIT") {
        return Some(Arm::ExportAudit);
    }
    if upper.starts_with("SHOW AUDIT IN DATABASE") {
        return Some(Arm::ShowAuditInDatabase);
    }
    if upper.starts_with("SHOW AUDIT WHERE") {
        return Some(Arm::ShowAuditWhere);
    }
    if upper.starts_with("SHOW AUDIT LOG") || upper.starts_with("SHOW AUDIT_LOG") {
        return Some(Arm::ShowAuditLog);
    }
    if upper.starts_with("SHOW TRIGGER DLQ") {
        return Some(Arm::ShowTriggerDlq);
    }
    if upper.starts_with("REQUEUE TRIGGER DLQ") {
        return Some(Arm::RequeueTriggerDlq);
    }
    if super::route_tokens::mentions(sql, "PUSH") {
        let t = super::route_tokens::RouteTokens::new(sql);
        if t.leads_with(&["CREATE", "OR", "REPLACE", "PUSH", "PROVIDER"])
            || t.leads_with(&["CREATE", "PUSH", "PROVIDER"])
        {
            return Some(Arm::CreatePushProvider);
        }
        if t.leads_with(&["DROP", "PUSH", "PROVIDER"]) {
            return Some(Arm::DropPushProvider);
        }
        if t.leads_with(&["SHOW", "PUSH", "PROVIDERS"]) {
            return Some(Arm::ShowPushProviders);
        }
        if t.leads_with(&["SHOW", "PUSH", "DEVICES"]) {
            return Some(Arm::ShowPushDevices);
        }
        if t.leads_with(&["SHOW", "PUSH", "DELIVERIES"]) {
            return Some(Arm::ShowPushDeliveries);
        }
        if t.leads_with(&["TEST", "PUSH"]) {
            return Some(Arm::TestPush);
        }
        if t.leads_with(&["REQUEUE", "PUSH", "DLQ"]) {
            return Some(Arm::RequeuePushDlq);
        }
    }
    if upper.starts_with("SHOW GRANTS") {
        return Some(Arm::ShowGrants);
    }
    if upper.starts_with("IMPERSONATE AUTH USER ") {
        return Some(Arm::Impersonate);
    }
    if upper.starts_with("STOP IMPERSONATION") {
        return Some(Arm::StopImpersonation);
    }
    if upper.starts_with("DELEGATE AUTH USER ") {
        return Some(Arm::Delegate);
    }
    if upper.starts_with("REVOKE DELEGATION ") {
        return Some(Arm::RevokeDelegation);
    }
    if upper.starts_with("SHOW DELEGATIONS") {
        return Some(Arm::ShowDelegations);
    }
    if session_admin::matches_show_sessions(upper) {
        return Some(Arm::ShowSessions);
    }
    if upper.starts_with("KILL SESSION ") {
        return Some(Arm::KillSession);
    }
    if upper.starts_with("KILL USER SESSIONS ") {
        return Some(Arm::KillUserSessions);
    }
    if upper.starts_with("VERIFY AUDIT CHAIN") {
        return Some(Arm::VerifyAuditChain);
    }
    if upper == "SHOW SERVER STATS" || upper.starts_with("SHOW SERVER STATS ") {
        return Some(Arm::ShowServerStats);
    }
    if upper == "SHOW STATS" || upper.starts_with("SHOW STATS ") {
        return Some(Arm::ShowStats);
    }
    if upper == "SHOW METRICS" || upper.starts_with("SHOW METRICS ") {
        return Some(Arm::ShowMetrics);
    }
    if upper == "SHOW MEMORY" || upper.starts_with("SHOW MEMORY ") {
        return Some(Arm::ShowMemory);
    }
    if upper.starts_with("EXPLAIN PERMISSION ") {
        return Some(Arm::ExplainPermission);
    }
    if upper.starts_with("EXPLAIN SCOPE ") {
        return Some(Arm::ExplainScope);
    }
    if upper.starts_with("SELECT NODEDB_ASSERT_VISIBLE(") {
        return Some(Arm::AssertVisible);
    }
    if upper.starts_with("DEFINE METERING DIMENSION ") {
        return Some(Arm::DefineMeteringDimension);
    }
    if upper.starts_with("SHOW USAGE FOR TENANT ") {
        return Some(Arm::ShowUsageForTenant);
    }
    if upper.starts_with("EXPORT USAGE ") {
        return Some(Arm::ExportUsage);
    }
    if upper == "SHOW USAGE" || upper == "SHOW USAGE;" || upper.starts_with("SHOW USAGE ") {
        return Some(Arm::ShowUsage);
    }
    if upper == "SHOW QUOTA" || upper == "SHOW QUOTA;" || upper.starts_with("SHOW QUOTA ") {
        return Some(Arm::ShowQuota);
    }
    if upper.starts_with("DEFINE QUOTA ") {
        return Some(Arm::DefineQuota);
    }
    if upper.starts_with("DROP QUOTA ") {
        return Some(Arm::DropQuota);
    }
    if upper.starts_with("SHOW QUOTAS") {
        return Some(Arm::ShowQuotas);
    }
    if upper.starts_with("CREATE ORG ")
        || upper.starts_with("ALTER ORG ")
        || upper.starts_with("DROP ORG ")
    {
        return Some(Arm::OrgDdl);
    }
    if upper.starts_with("SHOW ORGS") {
        return Some(Arm::ShowOrgs);
    }
    if upper.starts_with("SHOW MEMBERS OF ORG") {
        return Some(Arm::ShowOrgMembers);
    }
    if upper.starts_with("DEFINE SCOPE ") {
        return Some(Arm::DefineScope);
    }
    if upper.starts_with("DROP SCOPE ") {
        return Some(Arm::DropScope);
    }
    if upper.starts_with("GRANT SCOPE ") {
        return Some(Arm::GrantScope);
    }
    if upper.starts_with("REVOKE SCOPE ") {
        return Some(Arm::RevokeScope);
    }
    if upper.starts_with("ALTER SCOPE ") {
        return Some(Arm::AlterScope);
    }
    if upper.starts_with("SHOW MY SCOPES") {
        return Some(Arm::ShowMyScopes);
    }
    if upper.starts_with("SHOW SCOPES FOR ") {
        return Some(Arm::ShowScopesFor);
    }
    if upper.starts_with("RENEW SCOPE ") {
        return Some(Arm::RenewScope);
    }
    if upper.starts_with("SHOW SCOPE GRANTS") {
        return Some(Arm::ShowScopeGrants);
    }
    if upper.starts_with("SHOW SCOPE") {
        return Some(Arm::ShowScope);
    }
    if (upper.starts_with("DESCRIBE ") && !upper.starts_with("DESCRIBE SEQUENCE"))
        || upper.starts_with("\\D ")
    {
        return Some(Arm::DescribeCollection);
    }
    if upper.starts_with("UNDROP COLLECTION ") || upper.starts_with("UNDROP TABLE ") {
        return Some(Arm::UndropCollection);
    }
    if upper == "SHOW COLLECTIONS" || upper.starts_with("SHOW COLLECTIONS") {
        return Some(Arm::ShowCollections);
    }
    if upper.starts_with("SHOW INDEXES") || upper.starts_with("SHOW INDEX") {
        return Some(Arm::ShowIndexes);
    }
    if parse_drop_index(sql, upper, database_id).is_some() {
        return Some(Arm::DropIndex);
    }
    None
}

pub(super) fn recognizes(sql: &str, upper: &str) -> bool {
    classify(sql, upper, DatabaseId::DEFAULT).is_some()
}

pub(super) async fn try_string(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    sql: &str,
    upper: &str,
    database_id: DatabaseId,
    read_only: bool,
) -> Option<Result<Vec<DdlResult>, DdlError>> {
    if read_only && let Some(cmd) = introspection_prefix_write(sql) {
        return Some(Err(read_only_ddl_error(cmd)));
    }
    let arm = classify(sql, upper, database_id)?;
    let parts: Vec<&str> = sql.split_whitespace().collect();
    Some(match arm {
        Arm::AuditLogTruncation => Err(DdlError::new(
            "42501",
            "audit log cannot be manually truncated. Entries are pruned automatically by the retention policy (audit_retention_days in config).",
        )),
        Arm::ShowUsers => inspect::show_users(state, identity),
        Arm::ShowTenants => inspect::show_tenants(state, identity),
        Arm::ShowRoles => inspect::show_roles(state, identity),
        Arm::ShowSession => inspect::show_session(identity),
        Arm::ExportAudit => inspect_audit::export_audit_log(state, identity, &parts),
        Arm::ShowAuditInDatabase => inspect_audit::show_audit_in_database(state, identity, &parts),
        Arm::ShowAuditWhere => inspect_audit::show_audit_where(state, identity, &parts),
        Arm::ShowAuditLog => inspect_audit::show_audit_log(state, identity, &parts),
        Arm::ShowTriggerDlq => {
            let limit = match parts.get(3..5) {
                Some([keyword, value]) if keyword.eq_ignore_ascii_case("LIMIT") => {
                    match value.parse::<usize>() {
                        Ok(limit) => limit,
                        Err(_) => {
                            return Some(Err(DdlError::new(
                                "42601",
                                "syntax: SHOW TRIGGER DLQ [LIMIT <n>]",
                            )));
                        }
                    }
                }
                _ => DEFAULT_DLQ_LIMIT,
            };
            inspect::show_trigger_dlq(state, identity, limit)
        }
        Arm::RequeueTriggerDlq => {
            let Some(entry_id) = parts.get(3).and_then(|id| id.parse::<u64>().ok()) else {
                return Some(Err(DdlError::new(
                    "42601",
                    "syntax: REQUEUE TRIGGER DLQ <entry_id>",
                )));
            };
            inspect::requeue_trigger_dlq(state, identity, entry_id)
        }
        Arm::CreatePushProvider => {
            push::create_or_replace_provider(state, identity, sql, database_id).await
        }
        Arm::DropPushProvider => push::drop_provider(state, identity, sql, database_id).await,
        Arm::ShowPushProviders => push::show_providers(state, identity, database_id),
        Arm::ShowPushDevices => push::show_devices(state, identity, sql, database_id).await,
        Arm::ShowPushDeliveries => push::show_deliveries(state, identity, sql, database_id).await,
        Arm::TestPush => push::test_push_send(state, identity, sql, database_id).await,
        Arm::RequeuePushDlq => push::requeue_dlq(state, identity, sql, database_id).await,
        Arm::ShowGrants => inspect::show_grants(state, identity, &parts),
        Arm::Impersonate => impersonation::impersonate(state, identity, &parts),
        Arm::StopImpersonation => impersonation::stop_impersonation(state, identity, &parts),
        Arm::Delegate => impersonation::delegate(state, identity, &parts),
        Arm::RevokeDelegation => impersonation::revoke_delegation(state, identity, &parts),
        Arm::ShowDelegations => impersonation::show_delegations(state, identity, &parts),
        Arm::ShowSessions => session_admin::show_sessions(state, identity, sql),
        Arm::KillSession => session_admin::kill_session(state, identity, &parts),
        Arm::KillUserSessions => session_admin::kill_user_sessions(state, identity, &parts),
        Arm::VerifyAuditChain => session_admin::verify_audit_chain(state, identity, &parts),
        Arm::ShowServerStats | Arm::ShowStats => observability::show_server_stats(state, identity),
        Arm::ShowMetrics => observability::show_metrics(state, identity),
        Arm::ShowMemory => observability::show_memory(state, identity),
        Arm::ExplainPermission => {
            explain_ddl::explain_permission(state, identity, database_id, &parts)
        }
        Arm::ExplainScope => explain_ddl::explain_scope(state, identity, &parts),
        Arm::AssertVisible => explain_ddl::assert_visible(state, identity, database_id, sql),
        Arm::DefineMeteringDimension => metering_ddl::define_dimension(state, identity, &parts),
        Arm::ShowUsageForTenant => metering_ddl::show_usage_for_tenant(state, identity, &parts),
        Arm::ExportUsage => metering_ddl::export_usage(state, identity, &parts),
        Arm::ShowUsage => metering_ddl::show_usage(state, identity, &parts),
        Arm::ShowQuota => metering_ddl::show_quota(state, identity, &parts),
        Arm::DefineQuota => quota_ddl::define_quota(state, identity, &parts).await,
        Arm::DropQuota => quota_ddl::drop_quota(state, identity, &parts).await,
        Arm::ShowQuotas => quota_ddl::show_quotas(state, identity, &parts),
        Arm::OrgDdl => org_ddl::handle_org(state, identity, &parts),
        Arm::ShowOrgs => org_ddl::show_orgs(state, identity, &parts),
        Arm::ShowOrgMembers => org_ddl::show_members(state, identity, &parts),
        Arm::DefineScope => scope_ddl::define_scope(state, identity, &parts),
        Arm::DropScope => scope_ddl::drop_scope(state, identity, &parts),
        Arm::GrantScope => scope_ddl::grant_scope(state, identity, &parts).await,
        Arm::RevokeScope => scope_ddl::revoke_scope(state, identity, &parts).await,
        Arm::AlterScope => scope_query_ddl::alter_scope(state, identity, &parts),
        Arm::ShowMyScopes => scope_query_ddl::show_my_scopes(state, identity, &parts),
        Arm::ShowScopesFor => scope_query_ddl::show_scopes_for(state, identity, &parts),
        Arm::RenewScope => scope_ddl::renew_scope(state, identity, &parts).await,
        Arm::ShowScopeGrants => scope_ddl::show_scope_grants(state, identity, &parts),
        Arm::ShowScope => scope_ddl::show_scopes(state, identity, &parts),
        Arm::DescribeCollection => {
            collection::describe_collection(state, identity, &parts, database_id)
        }
        Arm::UndropCollection => {
            collection::undrop_collection(state, identity, &parts, database_id).await
        }
        Arm::ShowCollections => collection::show_collections(state, identity, database_id),
        Arm::ShowIndexes => collection::show_indexes(state, identity, &parts, database_id),
        Arm::DropIndex => {
            let request = parse_drop_index(sql, upper, database_id)?;
            if read_only {
                return Some(Err(read_only_ddl_error("DROP INDEX")));
            }
            collection::drop_index(state, identity, &request).await
        }
    })
}

/// Parse `DROP [<KIND>] INDEX [IF EXISTS] <name>`, returning `None` when the
/// statement is not a drop-index statement at all.
///
/// A trailing `ON <collection>` is accepted and ignored: the index name is
/// unique per database, so the collection adds nothing to the resolution.
fn parse_drop_index<'a>(
    sql: &'a str,
    upper: &str,
    database_id: crate::types::DatabaseId,
) -> Option<collection::DropIndexRequest<'a>> {
    use crate::control::security::catalog::IndexKind;

    let tokens: Vec<&str> = sql.split_whitespace().collect();
    let upper_tokens: Vec<&str> = upper.split_whitespace().collect();
    if upper_tokens.first() != Some(&"DROP") {
        return None;
    }

    // Optional kind qualifier between DROP and INDEX.
    let (kind, mut cursor) = match upper_tokens.get(1) {
        Some(&"INDEX") => (None, 2),
        Some(keyword) => match IndexKind::from_drop_keyword(keyword) {
            Some(kind) if upper_tokens.get(2) == Some(&"INDEX") => (Some(kind), 3),
            _ => return None,
        },
        None => return None,
    };

    // Optional IF EXISTS.
    let if_exists = upper_tokens.get(cursor) == Some(&"IF");
    if if_exists {
        if upper_tokens.get(cursor + 1) != Some(&"EXISTS") {
            return None;
        }
        cursor += 2;
    }

    let index_name = tokens.get(cursor)?.trim_end_matches(';');
    if index_name.is_empty() {
        return None;
    }
    // Only `ON <collection>` can follow. Any other tail goes to the SQL
    // planner, which reads it or refuses it.
    let tail: Vec<&str> = upper_tokens[cursor + 1..]
        .iter()
        .copied()
        .filter(|token| *token != ";")
        .collect();
    if !matches!(tail.as_slice(), [] | ["ON", _]) {
        return None;
    }

    Some(collection::DropIndexRequest {
        index_name,
        if_exists,
        kind,
        database_id,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn routed(sql: &str) -> Option<String> {
        parse_drop_index(sql, &sql.to_uppercase(), DatabaseId::DEFAULT)
            .map(|request| request.index_name.to_string())
    }

    #[test]
    fn drop_index_with_an_empty_tail_or_on_collection_takes_the_router_path() {
        assert_eq!(routed("DROP INDEX x").as_deref(), Some("x"));
        assert_eq!(routed("DROP INDEX x;").as_deref(), Some("x"));
        assert_eq!(routed("DROP INDEX IF EXISTS x ON t").as_deref(), Some("x"));
        assert_eq!(routed("DROP INDEX x ON t;").as_deref(), Some("x"));
    }

    #[test]
    fn drop_index_with_any_other_tail_goes_to_the_sql_planner() {
        assert_eq!(routed("DROP INDEX x CASCADE"), None);
        assert_eq!(routed("DROP INDEX x RESTRICT"), None);
        assert_eq!(routed("DROP INDEX x ON t CASCADE"), None);
        assert_eq!(routed("DROP INDEX x FOR SYSTEM_TIME AS OF 5"), None);
    }
}
