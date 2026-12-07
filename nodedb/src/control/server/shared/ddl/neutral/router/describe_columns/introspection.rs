// SPDX-License-Identifier: BUSL-1.1

//! Describe arms of `string_introspection.rs`, in its order.

use crate::control::server::response_shape::types::ColumnSpec;

use super::super::super::{
    collection, explain_ddl, impersonation, inspect, inspect_audit, metering_ddl, observability,
    org_ddl, quota_ddl, scope_ddl, scope_query_ddl, session_admin,
};

pub(super) fn describe(upper: &str) -> Option<&'static [ColumnSpec]> {
    if upper.starts_with("SHOW USERS") {
        return Some(inspect::USERS_COLUMNS);
    }
    if upper == "SHOW TENANTS" {
        return Some(inspect::TENANTS_COLUMNS);
    }
    if upper == "SHOW ROLES" || upper.starts_with("SHOW ROLES ") {
        return Some(inspect::ROLES_COLUMNS);
    }
    if upper.starts_with("SHOW SESSION") && !session_admin::matches_show_sessions(upper) {
        return Some(inspect::SESSION_COLUMNS);
    }
    if upper.starts_with("SHOW AUDIT IN DATABASE")
        || upper.starts_with("SHOW AUDIT WHERE")
        || upper.starts_with("SHOW AUDIT LOG")
        || upper.starts_with("SHOW AUDIT_LOG")
    {
        return Some(inspect_audit::AUDIT_COLUMNS);
    }
    if upper.starts_with("SHOW TRIGGER DLQ") {
        return Some(inspect::TRIGGER_DLQ_COLUMNS);
    }
    if upper.starts_with("SHOW GRANTS") {
        return Some(inspect::SHOW_GRANTS_COLUMNS);
    }
    if upper.starts_with("SHOW DELEGATIONS") {
        return Some(impersonation::SHOW_DELEGATIONS_COLUMNS);
    }
    if session_admin::matches_show_sessions(upper) {
        return Some(session_admin::SHOW_SESSIONS_COLUMNS);
    }
    if upper.starts_with("VERIFY AUDIT CHAIN") {
        return Some(session_admin::VERIFY_AUDIT_CHAIN_COLUMNS);
    }
    if upper == "SHOW SERVER STATS"
        || upper.starts_with("SHOW SERVER STATS ")
        || upper == "SHOW STATS"
        || upper.starts_with("SHOW STATS ")
        || upper == "SHOW METRICS"
        || upper.starts_with("SHOW METRICS ")
    {
        return Some(observability::KEY_VALUE_COLUMNS);
    }
    if upper == "SHOW MEMORY" || upper.starts_with("SHOW MEMORY ") {
        return Some(observability::SHOW_MEMORY_COLUMNS);
    }
    if upper.starts_with("EXPLAIN PERMISSION ") {
        return Some(explain_ddl::EXPLAIN_PERMISSION_COLUMNS);
    }
    if upper.starts_with("EXPLAIN SCOPE ") {
        return Some(explain_ddl::EXPLAIN_SCOPE_COLUMNS);
    }
    if upper.starts_with("SELECT NODEDB_ASSERT_VISIBLE(") {
        return Some(explain_ddl::ASSERT_VISIBLE_COLUMNS);
    }
    if upper.starts_with("SHOW USAGE FOR TENANT ") {
        return Some(metering_ddl::SHOW_USAGE_FOR_TENANT_COLUMNS);
    }
    if upper.starts_with("EXPORT USAGE ") {
        return Some(metering_ddl::EXPORT_USAGE_COLUMNS);
    }
    if upper == "SHOW USAGE" || upper == "SHOW USAGE;" || upper.starts_with("SHOW USAGE ") {
        return Some(metering_ddl::SHOW_USAGE_COLUMNS);
    }
    if upper == "SHOW QUOTA" || upper == "SHOW QUOTA;" || upper.starts_with("SHOW QUOTA ") {
        return Some(metering_ddl::SHOW_QUOTA_COLUMNS);
    }
    if upper.starts_with("SHOW QUOTAS") {
        return Some(quota_ddl::SHOW_QUOTAS_COLUMNS);
    }
    if upper.starts_with("SHOW ORGS") {
        return Some(org_ddl::SHOW_ORGS_COLUMNS);
    }
    if upper.starts_with("SHOW MEMBERS OF ORG") {
        return Some(org_ddl::SHOW_MEMBERS_COLUMNS);
    }
    if upper.starts_with("SHOW MY SCOPES") {
        return Some(scope_query_ddl::SHOW_MY_SCOPES_COLUMNS);
    }
    if upper.starts_with("SHOW SCOPES FOR ") {
        return Some(scope_query_ddl::SHOW_SCOPES_FOR_COLUMNS);
    }
    if upper.starts_with("SHOW SCOPE GRANTS") {
        return Some(scope_ddl::SHOW_SCOPE_GRANTS_COLUMNS);
    }
    if upper.starts_with("SHOW SCOPE") {
        let parts: Vec<&str> = upper.split_whitespace().collect();
        return Some(if scope_ddl::names_one_scope(&parts) {
            scope_ddl::SHOW_SCOPE_COLUMNS
        } else {
            scope_ddl::SHOW_SCOPES_COLUMNS
        });
    }
    if (upper.starts_with("DESCRIBE ") && !upper.starts_with("DESCRIBE SEQUENCE"))
        || upper.starts_with("\\D ")
    {
        return Some(collection::DESCRIBE_COLLECTION_COLUMNS);
    }
    if upper == "SHOW COLLECTIONS" || upper.starts_with("SHOW COLLECTIONS") {
        return Some(collection::COLLECTIONS_COLUMNS);
    }
    if upper.starts_with("SHOW INDEXES") || upper.starts_with("SHOW INDEX") {
        return Some(collection::SHOW_INDEXES_COLUMNS);
    }
    None
}
