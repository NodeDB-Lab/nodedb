// SPDX-License-Identifier: BUSL-1.1

//! Exhaustive write-classification of [`NodedbStatement`] for `READ ONLY`
//! transaction enforcement (`SQLSTATE 25006`).

#![deny(clippy::wildcard_enum_match_arm)]

use nodedb_sql::ddl_ast::statement::{
    AuthStmt, AutomationStmt, ClusterStmt, CollectionStmt, DatabaseStmt, GraphStmt, MiscStmt,
    NodedbStatement, PolicyStmt, StreamViewStmt,
};

use super::super::super::result::DdlError;

/// Construct a typed `SQLSTATE 25006` (`ReadOnlyTransaction`) DDL error.
pub(super) fn read_only_ddl_error(statement: &str) -> DdlError {
    DdlError::from_error(&crate::Error::ReadOnlyTransaction {
        statement: statement.to_owned(),
    })
}

/// Match string-dispatched write prefixes in `string_engine_ops`.
pub(super) fn engine_ops_prefix_write(upper: &str) -> Option<&'static str> {
    const PREFIXES: &[(&str, &str)] = &[
        ("SELECT RATE_RESET(", "rate_reset()"),
        ("SELECT RATE_RESET (", "rate_reset()"),
        ("SELECT TRANSFER(", "transfer()"),
        ("SELECT TRANSFER (", "transfer()"),
        ("SELECT TRANSFER_ITEM(", "transfer_item()"),
        ("SELECT TRANSFER_ITEM (", "transfer_item()"),
        ("CREATE SORTED INDEX ", "CREATE SORTED INDEX"),
        ("DROP SORTED INDEX ", "DROP SORTED INDEX"),
        ("SELECT KV_INCR(", "kv_incr()"),
        ("SELECT KV_INCR (", "kv_incr()"),
        ("SELECT KV_DECR(", "kv_decr()"),
        ("SELECT KV_DECR (", "kv_decr()"),
        ("SELECT KV_INCR_FLOAT(", "kv_incr_float()"),
        ("SELECT KV_INCR_FLOAT (", "kv_incr_float()"),
        ("SELECT KV_CAS(", "kv_cas()"),
        ("SELECT KV_CAS (", "kv_cas()"),
        ("SELECT KV_GETSET(", "kv_getset()"),
        ("SELECT KV_GETSET (", "kv_getset()"),
        ("CREATE TIMESERIES ", "CREATE TIMESERIES"),
        ("ALTER TIMESERIES ", "ALTER TIMESERIES"),
        ("REWRITE PARTITIONS ", "REWRITE PARTITIONS"),
        ("REFRESH MATERIALIZED VIEW", "REFRESH MATERIALIZED VIEW"),
        ("CREATE VECTOR INDEX ", "CREATE VECTOR INDEX"),
        ("CREATE FULLTEXT INDEX ", "CREATE FULLTEXT INDEX"),
        ("CREATE SEARCH INDEX ", "CREATE SEARCH INDEX"),
        ("CREATE SPARSE INDEX ", "CREATE SPARSE INDEX"),
        ("CREATE SPATIAL INDEX ", "CREATE SPATIAL INDEX"),
        ("DEFINE FIELD ", "DEFINE FIELD"),
        ("DEFINE EVENT ", "DEFINE EVENT"),
        ("REMOVE EVENT ", "REMOVE EVENT"),
    ];
    PREFIXES
        .iter()
        .find_map(|(prefix, cmd)| upper.starts_with(prefix).then_some(*cmd))
}

/// Match string-dispatched write prefixes in `string_introspection`.
pub(super) fn introspection_prefix_write(sql: &str) -> Option<&'static str> {
    let tokens = super::route_tokens::RouteTokens::new(sql);
    const SEQUENCES: &[(&[&str], &str)] = &[
        (&["REQUEUE", "TRIGGER", "DLQ"], "REQUEUE TRIGGER DLQ"),
        (
            &["CREATE", "OR", "REPLACE", "PUSH", "PROVIDER"],
            "CREATE OR REPLACE PUSH PROVIDER",
        ),
        (&["CREATE", "PUSH", "PROVIDER"], "CREATE PUSH PROVIDER"),
        (&["DROP", "PUSH", "PROVIDER"], "DROP PUSH PROVIDER"),
        (&["TEST", "PUSH"], "TEST PUSH"),
        (&["REQUEUE", "PUSH", "DLQ"], "REQUEUE PUSH DLQ"),
        (&["IMPERSONATE", "AUTH", "USER"], "IMPERSONATE AUTH USER"),
        (&["STOP", "IMPERSONATION"], "STOP IMPERSONATION"),
        (&["DELEGATE", "AUTH", "USER"], "DELEGATE AUTH USER"),
        (&["REVOKE", "DELEGATION"], "REVOKE DELEGATION"),
        (&["KILL", "SESSION"], "KILL SESSION"),
        (&["KILL", "USER", "SESSIONS"], "KILL USER SESSIONS"),
        (
            &["DEFINE", "METERING", "DIMENSION"],
            "DEFINE METERING DIMENSION",
        ),
        (&["DEFINE", "QUOTA"], "DEFINE QUOTA"),
        (&["DROP", "QUOTA"], "DROP QUOTA"),
        (&["CREATE", "ORG"], "CREATE ORG"),
        (&["ALTER", "ORG"], "ALTER ORG"),
        (&["DROP", "ORG"], "DROP ORG"),
        (&["DEFINE", "SCOPE"], "DEFINE SCOPE"),
        (&["DROP", "SCOPE"], "DROP SCOPE"),
        (&["GRANT", "SCOPE"], "GRANT SCOPE"),
        (&["REVOKE", "SCOPE"], "REVOKE SCOPE"),
        (&["ALTER", "SCOPE"], "ALTER SCOPE"),
        (&["RENEW", "SCOPE"], "RENEW SCOPE"),
        (&["UNDROP", "COLLECTION"], "UNDROP COLLECTION"),
        (&["UNDROP", "TABLE"], "UNDROP TABLE"),
    ];
    SEQUENCES
        .iter()
        .find_map(|(seq, cmd)| tokens.leads_with(seq).then_some(*cmd))
}

/// Return the SQL/command verb if `stmt` mutates database, schema, security,
/// cluster, or graph state (disallowed in a `READ ONLY` transaction).
pub(super) fn stmt_write_command(stmt: &NodedbStatement) -> Option<&'static str> {
    match stmt {
        NodedbStatement::Collection(op) => match op {
            CollectionStmt::DescribeCollection { .. }
            | CollectionStmt::ShowCollections
            | CollectionStmt::ShowIndexes { .. }
            | CollectionStmt::DescribeSequence { .. }
            | CollectionStmt::ShowSequences => None,
            CollectionStmt::CreateCollection { .. } => Some("CREATE COLLECTION"),
            CollectionStmt::CreateTable { .. } => Some("CREATE TABLE"),
            CollectionStmt::DropCollection { .. } => Some("DROP TABLE"),
            CollectionStmt::UndropCollection { .. } => Some("UNDROP COLLECTION"),
            CollectionStmt::AlterCollection { .. } => Some("ALTER TABLE"),
            CollectionStmt::CreateIndex { .. } => Some("CREATE INDEX"),
            CollectionStmt::DropIndex { .. } => Some("DROP INDEX"),
            CollectionStmt::Reindex { .. } => Some("REINDEX"),
            CollectionStmt::CreateSequence { .. } => Some("CREATE SEQUENCE"),
            CollectionStmt::DropSequence { .. } => Some("DROP SEQUENCE"),
            CollectionStmt::AlterSequence { .. } => Some("ALTER SEQUENCE"),
        },
        NodedbStatement::Automation(op) => match op {
            AutomationStmt::ShowTriggers { .. }
            | AutomationStmt::ShowSchedules
            | AutomationStmt::ShowScheduleHistory { .. }
            | AutomationStmt::ShowAlerts
            | AutomationStmt::ShowAlertStatus { .. } => None,
            AutomationStmt::CreateTrigger { .. } => Some("CREATE TRIGGER"),
            AutomationStmt::DropTrigger { .. } => Some("DROP TRIGGER"),
            AutomationStmt::AlterTrigger { .. } => Some("ALTER TRIGGER"),
            AutomationStmt::CreateSchedule { .. } => Some("CREATE SCHEDULE"),
            AutomationStmt::DropSchedule { .. } => Some("DROP SCHEDULE"),
            AutomationStmt::AlterSchedule { .. } => Some("ALTER SCHEDULE"),
            AutomationStmt::CreateAlert { .. } => Some("CREATE ALERT"),
            AutomationStmt::DropAlert { .. } => Some("DROP ALERT"),
            AutomationStmt::AlterAlert { .. } => Some("ALTER ALERT"),
        },
        NodedbStatement::StreamView(op) => match op {
            StreamViewStmt::ShowChangeStreams
            | StreamViewStmt::ShowConsumerGroups { .. }
            | StreamViewStmt::ShowMaterializedViews
            | StreamViewStmt::ShowContinuousAggregates => None,
            StreamViewStmt::CreateChangeStream { .. } => Some("CREATE CHANGE STREAM"),
            StreamViewStmt::DropChangeStream { .. } => Some("DROP CHANGE STREAM"),
            StreamViewStmt::AlterChangeStream { .. } => Some("ALTER CHANGE STREAM"),
            StreamViewStmt::CreateConsumerGroup { .. } => Some("CREATE CONSUMER GROUP"),
            StreamViewStmt::DropConsumerGroup { .. } => Some("DROP CONSUMER GROUP"),
            StreamViewStmt::CreateMaterializedView { .. } => Some("CREATE MATERIALIZED VIEW"),
            StreamViewStmt::DropMaterializedView { .. } => Some("DROP MATERIALIZED VIEW"),
            StreamViewStmt::CreateContinuousAggregate { .. } => Some("CREATE CONTINUOUS AGGREGATE"),
            StreamViewStmt::DropContinuousAggregate { .. } => Some("DROP CONTINUOUS AGGREGATE"),
            StreamViewStmt::RefreshContinuousAggregate { .. } => {
                Some("REFRESH CONTINUOUS AGGREGATE")
            }
        },
        NodedbStatement::Policy(op) => match op {
            PolicyStmt::ShowRlsPolicies { .. }
            | PolicyStmt::ShowRedactionPolicies { .. }
            | PolicyStmt::ShowRetentionPolicies
            | PolicyStmt::ShowTypes
            | PolicyStmt::ShowSynonymGroups
            | PolicyStmt::ShowConflictPolicy { .. } => None,
            PolicyStmt::CreateRlsPolicy { .. } => Some("CREATE RLS POLICY"),
            PolicyStmt::DropRlsPolicy { .. } => Some("DROP RLS POLICY"),
            PolicyStmt::CreateRedactionPolicy { .. } => Some("CREATE REDACTION POLICY"),
            PolicyStmt::DropRedactionPolicy { .. } => Some("DROP REDACTION POLICY"),
            PolicyStmt::CreateRetentionPolicy { .. } => Some("CREATE RETENTION POLICY"),
            PolicyStmt::DropRetentionPolicy { .. } => Some("DROP RETENTION POLICY"),
            PolicyStmt::AlterRetentionPolicy { .. } => Some("ALTER RETENTION POLICY"),
            PolicyStmt::CreateEnumType { .. } | PolicyStmt::CreateCompositeType { .. } => {
                Some("CREATE TYPE")
            }
            PolicyStmt::DropType { .. } => Some("DROP TYPE"),
            PolicyStmt::AlterTypeAddValue { .. } => Some("ALTER TYPE"),
            PolicyStmt::CreateSynonymGroup { .. } => Some("CREATE SYNONYM GROUP"),
            PolicyStmt::DropSynonymGroup { .. } => Some("DROP SYNONYM GROUP"),
        },
        NodedbStatement::Database(op) => match op {
            DatabaseStmt::ShowDatabases
            | DatabaseStmt::ShowDatabaseQuota { .. }
            | DatabaseStmt::ShowDatabaseUsage { .. }
            | DatabaseStmt::ShowDatabaseLineage { .. }
            | DatabaseStmt::ShowTenantQuotaInDatabase { .. }
            | DatabaseStmt::ShowTenantUsageInDatabase { .. }
            | DatabaseStmt::ShowTenants
            | DatabaseStmt::ShowTenantByIdentifier { .. }
            | DatabaseStmt::ShowTenantsFilteredByName { .. }
            | DatabaseStmt::UseDatabase { .. }
            | DatabaseStmt::ShowDatabaseMirrorStatus { .. }
            | DatabaseStmt::BackupDatabase { .. }
            | DatabaseStmt::BackupTenant { .. }
            | DatabaseStmt::RestoreDatabase { dry_run: true, .. }
            | DatabaseStmt::RestoreTenant { dry_run: true, .. } => None,
            DatabaseStmt::CreateDatabase { .. } => Some("CREATE DATABASE"),
            DatabaseStmt::DropDatabase { .. } => Some("DROP DATABASE"),
            DatabaseStmt::AlterDatabase { .. } => Some("ALTER DATABASE"),
            DatabaseStmt::AlterTenant { .. } => Some("ALTER TENANT"),
            DatabaseStmt::MoveTenant { .. } => Some("MOVE TENANT"),
            DatabaseStmt::CloneDatabase { .. } => Some("CLONE DATABASE"),
            DatabaseStmt::MirrorDatabase { .. } => Some("MIRROR DATABASE"),
            DatabaseStmt::RestoreDatabase { dry_run: false, .. } => Some("RESTORE DATABASE"),
            DatabaseStmt::RestoreTenant { dry_run: false, .. } => Some("RESTORE TENANT"),
        },
        NodedbStatement::Cluster(op) => match op {
            ClusterStmt::ShowNodes
            | ClusterStmt::ShowNode { .. }
            | ClusterStmt::ShowCluster
            | ClusterStmt::ShowMigrations
            | ClusterStmt::ShowRanges
            | ClusterStmt::ShowRouting
            | ClusterStmt::ShowSchemaVersion
            | ClusterStmt::ShowPeerHealth
            | ClusterStmt::ShowRaftGroups
            | ClusterStmt::ShowRaftGroup { .. }
            | ClusterStmt::ShowStorage { .. }
            | ClusterStmt::ShowCompactionStatus => None,
            ClusterStmt::RemoveNode { .. } => Some("REMOVE NODE"),
            ClusterStmt::Rebalance => Some("REBALANCE"),
            ClusterStmt::AlterRaftGroup { .. } => Some("ALTER RAFT GROUP"),
            ClusterStmt::Analyze { .. } => Some("ANALYZE"),
            ClusterStmt::Compact { .. } => Some("COMPACT"),
        },
        NodedbStatement::Auth(op) => match op {
            AuthStmt::ShowUsers
            | AuthStmt::ShowPermissions { .. }
            | AuthStmt::ShowGrants { .. }
            | AuthStmt::ShowOidcProviders => None,
            AuthStmt::CreateUser { .. } => Some("CREATE USER"),
            AuthStmt::DropUser { .. } => Some("DROP USER"),
            AuthStmt::AlterUser { .. } => Some("ALTER USER"),
            AuthStmt::AlterRole { .. } => Some("ALTER ROLE"),
            AuthStmt::GrantRole { .. }
            | AuthStmt::GrantPermission { .. }
            | AuthStmt::GrantDatabasePermission { .. } => Some("GRANT"),
            AuthStmt::RevokeRole { .. }
            | AuthStmt::RevokePermission { .. }
            | AuthStmt::RevokeDatabasePermission { .. } => Some("REVOKE"),
            AuthStmt::CreateOidcProvider { .. } => Some("CREATE OIDC PROVIDER"),
            AuthStmt::AlterOidcProviderClaimMapping { .. } => Some("ALTER OIDC PROVIDER"),
            AuthStmt::DropOidcProvider { .. } => Some("DROP OIDC PROVIDER"),
        },
        NodedbStatement::Graph(op) => match op {
            GraphStmt::GraphTraverse { .. }
            | GraphStmt::GraphNeighbors { .. }
            | GraphStmt::GraphPath { .. }
            | GraphStmt::GraphAlgo { .. }
            | GraphStmt::MatchQuery { .. }
            | GraphStmt::GraphRagFusion { .. }
            | GraphStmt::ShowGraphStats { .. } => None,
            GraphStmt::GraphInsertEdge { .. } => Some("GRAPH INSERT EDGE"),
            GraphStmt::GraphDeleteEdge { .. } => Some("GRAPH DELETE EDGE"),
            GraphStmt::GraphSetLabels { .. } => Some("GRAPH SET LABELS"),
        },
        NodedbStatement::Misc(op) => match op {
            MiscStmt::ShowAuditLog
            | MiscStmt::ShowConstraints { .. }
            | MiscStmt::ShowTypeGuards { .. }
            | MiscStmt::ShowCredentials
            | MiscStmt::CopyToFile { .. } => None,
            MiscStmt::CreateSpatialRefSys { .. } => Some("CREATE SPATIAL_REF_SYS"),
            MiscStmt::DropSpatialRefSys { .. } => Some("DROP SPATIAL_REF_SYS"),
            MiscStmt::CreateCredential { .. } => Some("CREATE CREDENTIAL"),
            MiscStmt::DropCredential { .. } => Some("DROP CREDENTIAL"),
            MiscStmt::CopyFromFile { .. } | MiscStmt::CopyFromStdin { .. } => Some("COPY"),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::super::string_introspection::recognizes;
    use super::introspection_prefix_write;

    #[test]
    fn push_routing_and_read_only_skip_comments_and_extra_whitespace() {
        let create =
            "/* c */ CREATE  OR\nREPLACE PUSH PROVIDER fcm WITH (service_account_json='x')";
        assert!(recognizes(create, &create.to_uppercase()));
        assert_eq!(
            introspection_prefix_write(create),
            Some("CREATE OR REPLACE PUSH PROVIDER")
        );
        let test = "-- c\nTEST  PUSH\tTO  TOKEN 'tok'";
        assert!(recognizes(test, &test.to_uppercase()));
        assert_eq!(introspection_prefix_write(test), Some("TEST PUSH"));
        let show = "/* c */ SHOW\nPUSH\tDEVICES";
        assert!(recognizes(show, &show.to_uppercase()));
        assert_eq!(introspection_prefix_write(show), None);
    }
}
