// SPDX-License-Identifier: BUSL-1.1

//! Describe arms of the `typed_*.rs` router files: statements the typed parser
//! recognises and the router dispatches by variant.

use nodedb_sql::ddl_ast::{
    AuthStmt, AutomationStmt, CollectionStmt, DatabaseStmt, GraphStmt, MiscStmt, NodedbStatement,
    PolicyStmt,
};

use crate::control::server::response_shape::types::ColumnSpec;

use super::super::super::{
    conflict_policy, credential, custom_type, graph_ops, inspect, oidc, redaction, rls, sequence,
    synonym_group, trigger,
};

pub(super) fn describe(statement: &NodedbStatement) -> Option<&'static [ColumnSpec]> {
    Some(match statement {
        NodedbStatement::Auth(AuthStmt::ShowPermissions { .. }) => {
            inspect::SHOW_PERMISSIONS_COLUMNS
        }
        NodedbStatement::Auth(AuthStmt::ShowOidcProviders) => oidc::SHOW_OIDC_PROVIDERS_COLUMNS,
        NodedbStatement::Automation(AutomationStmt::ShowTriggers { .. }) => {
            trigger::SHOW_TRIGGERS_COLUMNS
        }
        NodedbStatement::Collection(CollectionStmt::DescribeSequence { .. }) => {
            sequence::DESCRIBE_SEQUENCE_COLUMNS
        }
        NodedbStatement::Collection(CollectionStmt::ShowSequences) => {
            sequence::SHOW_SEQUENCES_COLUMNS
        }
        NodedbStatement::Database(
            DatabaseStmt::ShowTenantByIdentifier { .. }
            | DatabaseStmt::ShowTenantsFilteredByName { .. },
        ) => inspect::TENANTS_COLUMNS,
        NodedbStatement::Misc(MiscStmt::ShowCredentials) => credential::SHOW_CREDENTIALS_COLUMNS,
        NodedbStatement::Policy(PolicyStmt::ShowRlsPolicies { .. }) => {
            rls::SHOW_RLS_POLICIES_COLUMNS
        }
        NodedbStatement::Policy(PolicyStmt::ShowRedactionPolicies { .. }) => {
            redaction::SHOW_REDACTION_POLICIES_COLUMNS
        }
        NodedbStatement::Policy(PolicyStmt::ShowTypes) => custom_type::SHOW_TYPES_COLUMNS,
        NodedbStatement::Policy(PolicyStmt::ShowSynonymGroups) => {
            synonym_group::SHOW_SYNONYM_GROUPS_COLUMNS
        }
        NodedbStatement::Policy(PolicyStmt::ShowConflictPolicy { .. }) => {
            conflict_policy::SHOW_CONFLICT_POLICY_COLUMNS
        }
        NodedbStatement::Graph(
            GraphStmt::GraphTraverse { .. }
            | GraphStmt::GraphNeighbors { .. }
            | GraphStmt::GraphPath { .. },
        ) => graph_ops::GRAPH_RESULT_COLUMNS,
        NodedbStatement::Graph(GraphStmt::ShowGraphStats { verbose, .. }) => {
            if *verbose {
                graph_ops::GRAPH_STATS_VERBOSE_COLUMNS
            } else {
                graph_ops::GRAPH_STATS_COMPACT_COLUMNS
            }
        }
        _ => return None,
    })
}
