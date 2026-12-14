// SPDX-License-Identifier: BUSL-1.1

//! String-recognized versioning DDL arms: version history, maintenance,
//! cluster management, vector-index lifecycle, vector-model metadata, and
//! graph index / tree operations.

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::session::{DmlTxnCtx, TransactionState};
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::super::result::{DdlError, DdlResult};
use super::super::cluster;
use super::super::collection;
use super::super::maintenance;
use super::super::tree_ops;
use super::super::version_history;
use super::read_only::read_only_ddl_error;
use super::route_tokens::{RouteTokens, mentions};
use super::sync_wait;

enum Arm {
    CreateCheckpoint,
    DropCheckpoint,
    ShowVersions,
    SelectAtVersion,
    SelectDiff,
    RestoreSetVersion,
    CompactHistory,
    Analyze,
    Compact,
    ShowStorage,
    ShowCompactionStatus,
    ShowCluster,
    ShowRaftGroups,
    ShowRaftGroup,
    ShowMigrations,
    Rebalance,
    ShowPeerHealth,
    ShowNodes,
    ShowNode,
    RemoveNode,
    ShowRanges,
    ShowRouting,
    ShowSchemaVersion,
    CreateRestorePoint,
    ShowRestorePoints,
    ShowVectorIndex,
    AlterVectorIndex(VectorIndexClause),
    SetVectorMetadata,
    ShowVectorModels,
    VectorMetadataQuery,
    CreateGraphIndex,
    TreeSum,
    TreeChildren,
}

fn classify(sql: &str, upper: &str) -> Option<Arm> {
    if upper.starts_with("CREATE CHECKPOINT ") {
        return Some(Arm::CreateCheckpoint);
    }
    if upper.starts_with("DROP CHECKPOINT ") {
        return Some(Arm::DropCheckpoint);
    }
    if upper.starts_with("SHOW VERSIONS OF ") {
        return Some(Arm::ShowVersions);
    }
    if is_select_at_version(sql) {
        return Some(Arm::SelectAtVersion);
    }
    if upper.starts_with("SELECT DIFF(") || upper.starts_with("SELECT DIFF (") {
        return Some(Arm::SelectDiff);
    }
    if is_restore_set_version(sql) {
        return Some(Arm::RestoreSetVersion);
    }
    if upper.starts_with("COMPACT HISTORY ON ") {
        return Some(Arm::CompactHistory);
    }
    if upper.starts_with("ANALYZE ") {
        return Some(Arm::Analyze);
    }
    if upper.starts_with("COMPACT ") {
        return Some(Arm::Compact);
    }
    if upper.starts_with("SHOW STORAGE ") {
        return Some(Arm::ShowStorage);
    }
    if upper == "SHOW COMPACTION STATUS" || upper.starts_with("SHOW COMPACTION STATUS ") {
        return Some(Arm::ShowCompactionStatus);
    }
    if upper.starts_with("SHOW CLUSTER") {
        return Some(Arm::ShowCluster);
    }
    if upper.starts_with("SHOW RAFT GROUPS") {
        return Some(Arm::ShowRaftGroups);
    }
    if upper.starts_with("SHOW RAFT GROUP ") {
        return Some(Arm::ShowRaftGroup);
    }
    if upper.starts_with("SHOW MIGRATIONS") {
        return Some(Arm::ShowMigrations);
    }
    if upper.starts_with("REBALANCE") {
        return Some(Arm::Rebalance);
    }
    if upper.starts_with("SHOW PEER HEALTH") {
        return Some(Arm::ShowPeerHealth);
    }
    if upper.starts_with("SHOW NODES") {
        return Some(Arm::ShowNodes);
    }
    if upper.starts_with("SHOW NODE ") {
        return Some(Arm::ShowNode);
    }
    if upper.starts_with("REMOVE NODE ") {
        return Some(Arm::RemoveNode);
    }
    if upper.starts_with("SHOW RANGES") {
        return Some(Arm::ShowRanges);
    }
    if upper.starts_with("SHOW ROUTING") {
        return Some(Arm::ShowRouting);
    }
    if upper.starts_with("SHOW SCHEMA VERSION") {
        return Some(Arm::ShowSchemaVersion);
    }
    if upper == "CREATE RESTORE POINT" || upper.starts_with("CREATE RESTORE POINT ") {
        return Some(Arm::CreateRestorePoint);
    }
    if upper.starts_with("SHOW RESTORE POINTS") {
        return Some(Arm::ShowRestorePoints);
    }
    if upper.starts_with("SHOW VECTOR INDEX ") {
        return Some(Arm::ShowVectorIndex);
    }
    if let Some(clause) = alter_vector_index_clause(sql) {
        return Some(Arm::AlterVectorIndex(clause));
    }
    if is_set_vector_metadata(sql) {
        return Some(Arm::SetVectorMetadata);
    }
    if upper.starts_with("SHOW VECTOR MODELS") {
        return Some(Arm::ShowVectorModels);
    }
    if upper.starts_with("SELECT VECTOR_METADATA(") || upper.starts_with("SELECT VECTOR_METADATA (")
    {
        return Some(Arm::VectorMetadataQuery);
    }
    if upper.starts_with("CREATE GRAPH INDEX ") {
        return Some(Arm::CreateGraphIndex);
    }
    if upper.starts_with("SELECT TREE_SUM") || upper.starts_with("TREE_SUM") {
        return Some(Arm::TreeSum);
    }
    if upper.starts_with("SELECT TREE_CHILDREN") || upper.starts_with("TREE_CHILDREN") {
        return Some(Arm::TreeChildren);
    }
    None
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
    txn_ctx: &DmlTxnCtx<'_>,
    read_only: bool,
) -> Option<Result<Vec<DdlResult>, DdlError>> {
    let arm = classify(sql, upper)?;
    if matches!(arm, Arm::RestoreSetVersion) && restore_forbidden_in_transaction(txn_ctx) {
        return Some(Err(DdlError::from_error(
            &crate::Error::CrdtApplyForbiddenInTransaction,
        )));
    }
    if read_only {
        let cmd = match arm {
            Arm::CreateCheckpoint => Some("CREATE CHECKPOINT"),
            Arm::DropCheckpoint => Some("DROP CHECKPOINT"),
            Arm::RestoreSetVersion => Some("RESTORE"),
            Arm::CompactHistory => Some("COMPACT HISTORY"),
            Arm::Analyze => Some("ANALYZE"),
            Arm::Compact => Some("COMPACT"),
            Arm::Rebalance => Some("REBALANCE"),
            Arm::RemoveNode => Some("REMOVE NODE"),
            Arm::CreateRestorePoint => Some("CREATE RESTORE POINT"),
            Arm::AlterVectorIndex(_) => Some("ALTER VECTOR INDEX"),
            Arm::SetVectorMetadata => Some("ALTER COLLECTION"),
            Arm::CreateGraphIndex => Some("CREATE GRAPH INDEX"),
            _ => None,
        };
        if let Some(cmd) = cmd {
            return Some(Err(read_only_ddl_error(cmd)));
        }
    }
    Some(match arm {
        Arm::CreateCheckpoint => {
            version_history::checkpoint::create_checkpoint(state, identity, database_id, sql).await
        }
        Arm::DropCheckpoint => {
            version_history::checkpoint::drop_checkpoint(state, identity, database_id, sql).await
        }
        Arm::ShowVersions => {
            version_history::show_versions::show_versions(state, identity, database_id, sql)
        }
        Arm::SelectAtVersion => {
            version_history::at_version::select_at_version(state, identity, database_id, sql).await
        }
        Arm::SelectDiff => {
            version_history::diff::select_diff(state, identity, database_id, sql).await
        }
        Arm::RestoreSetVersion => {
            let result =
                version_history::restore::restore_version(state, identity, database_id, sql).await;
            sync_wait::confirmed(state, database_id, result).await
        }
        Arm::CompactHistory => {
            version_history::compact::compact_history(state, identity, database_id, sql).await
        }
        Arm::Analyze => maintenance::handle_analyze(state, identity, sql, database_id).await,
        Arm::Compact => {
            let parts: Vec<&str> = sql.split_whitespace().collect();
            maintenance::handle_compact(state, identity, &parts, database_id).await
        }
        Arm::ShowStorage => {
            let parts: Vec<&str> = sql.split_whitespace().collect();
            maintenance::handle_show_storage(state, identity, &parts, database_id)
        }
        Arm::ShowCompactionStatus => maintenance::handle_show_compaction_status(state, identity),
        Arm::ShowCluster => cluster::show_cluster(state, identity),
        Arm::ShowRaftGroups => cluster::show_raft_groups(state, identity),
        Arm::ShowRaftGroup => {
            let parts: Vec<&str> = sql.split_whitespace().collect();
            cluster::show_raft_group(state, identity, &parts)
        }
        Arm::ShowMigrations => cluster::show_migrations(state, identity),
        Arm::Rebalance => cluster::rebalance(state, identity),
        Arm::ShowPeerHealth => cluster::show_peer_health(state, identity),
        Arm::ShowNodes => cluster::show_nodes(state, identity),
        Arm::ShowNode => {
            let parts: Vec<&str> = sql.split_whitespace().collect();
            cluster::show_node(state, identity, &parts)
        }
        Arm::RemoveNode => {
            let parts: Vec<&str> = sql.split_whitespace().collect();
            cluster::remove_node(state, identity, &parts)
        }
        Arm::ShowRanges => cluster::show_ranges(state, identity),
        Arm::ShowRouting => cluster::show_routing(state, identity),
        Arm::ShowSchemaVersion => cluster::show_schema_version(state, identity),
        Arm::CreateRestorePoint => cluster::create_restore_point(state, identity).await,
        Arm::ShowRestorePoints => cluster::show_restore_points(state, identity),
        Arm::ShowVectorIndex => {
            maintenance::handle_show_vector_index(state, identity, database_id, sql).await
        }
        Arm::AlterVectorIndex(clause) => match clause {
            VectorIndexClause::Seal => {
                maintenance::handle_alter_vector_index_seal(state, identity, database_id, sql).await
            }
            VectorIndexClause::Compact => {
                maintenance::handle_alter_vector_index_compact(state, identity, database_id, sql)
                    .await
            }
            VectorIndexClause::Set => {
                maintenance::handle_alter_vector_index_set(state, identity, database_id, sql).await
            }
        },
        Arm::SetVectorMetadata => {
            collection::handle_set_vector_metadata(state, identity, sql, database_id).await
        }
        Arm::ShowVectorModels => {
            collection::handle_show_vector_models(state, identity, database_id)
        }
        Arm::VectorMetadataQuery => {
            let inner = sql
                .find('(')
                .and_then(|start| sql.rfind(')').and_then(|end| sql.get(start + 1..end)));
            if let Some(args_str) = inner {
                let args: Vec<&str> = args_str
                    .split(',')
                    .map(|s| s.trim().trim_matches('\'').trim_matches('"'))
                    .collect();
                if args.len() >= 2 && !args[0].is_empty() && !args[1].is_empty() {
                    return Some(collection::handle_vector_metadata_query(
                        state,
                        identity,
                        database_id,
                        &args[0].to_lowercase(),
                        &args[1].to_lowercase(),
                    ));
                }
            }
            Err(DdlError::new(
                "42601",
                "usage: SELECT VECTOR_METADATA('collection', 'column')",
            ))
        }
        Arm::CreateGraphIndex => {
            tree_ops::create_graph_index(state, identity, database_id, sql).await
        }
        Arm::TreeSum => {
            tree_ops::tree_sum(
                state,
                identity,
                database_id,
                sql,
                txn_ctx.linearizable_reads(),
            )
            .await
        }
        Arm::TreeChildren => {
            tree_ops::tree_children(
                state,
                identity,
                database_id,
                sql,
                txn_ctx.linearizable_reads(),
            )
            .await
        }
    })
}

fn restore_forbidden_in_transaction(txn_ctx: &DmlTxnCtx<'_>) -> bool {
    txn_ctx.sessions.transaction_state(txn_ctx.session_id) != TransactionState::Idle
}

/// `SELECT ... FROM <collection> AT VERSION '<checkpoint>' ...`: the clause
/// follows the collection name.
pub(super) fn is_select_at_version(sql: &str) -> bool {
    if !mentions(sql, "VERSION") {
        return false;
    }
    let tokens = RouteTokens::new(sql);
    tokens.leads_with(&["SELECT"])
        && tokens
            .top_level_word_from(1, "FROM")
            .is_some_and(|from| tokens.phrase_at(tokens.skip_name(from + 1), &["AT", "VERSION"]))
}

/// `RESTORE <collection> SET VERSION = '<checkpoint>' ...`.
fn is_restore_set_version(sql: &str) -> bool {
    if !mentions(sql, "RESTORE") {
        return false;
    }
    let tokens = RouteTokens::new(sql);
    tokens.leads_with(&["RESTORE"]) && tokens.phrase_at(tokens.skip_name(1), &["SET", "VERSION"])
}

/// `ALTER COLLECTION <collection> SET VECTOR METADATA ON <column> ...`.
fn is_set_vector_metadata(sql: &str) -> bool {
    if !mentions(sql, "METADATA") {
        return false;
    }
    let tokens = RouteTokens::new(sql);
    tokens.leads_with(&["ALTER", "COLLECTION"])
        && tokens.phrase_at(tokens.skip_name(2), &["SET", "VECTOR", "METADATA", "ON"])
}

/// The clause of an `ALTER VECTOR INDEX ON <collection>.<column>` form.
#[derive(Debug, PartialEq, Eq)]
enum VectorIndexClause {
    Seal,
    Compact,
    Set,
}

/// The index name between `INDEX` and `ON` is optional: `ALTER VECTOR INDEX
/// [<name>] ON <target> <clause>`. The handler resolves the index from the
/// target either way.
fn alter_vector_index_clause(sql: &str) -> Option<VectorIndexClause> {
    if !mentions(sql, "VECTOR") {
        return None;
    }
    let tokens = RouteTokens::new(sql);
    if !tokens.leads_with(&["ALTER", "VECTOR", "INDEX"]) {
        return None;
    }
    let on = if tokens.phrase_at(3, &["ON"]) {
        3
    } else {
        tokens.skip_name(3)
    };
    if !tokens.phrase_at(on, &["ON"]) {
        return None;
    }
    let clause = tokens.skip_name(on + 1);
    [
        ("SEAL", VectorIndexClause::Seal),
        ("COMPACT", VectorIndexClause::Compact),
        ("SET", VectorIndexClause::Set),
    ]
    .into_iter()
    .find(|(word, _)| tokens.phrase_at(clause, &[word]))
    .map(|(_, clause)| clause)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::server::shared::session::{SessionId, SessionStore};

    #[test]
    fn at_version_is_routed_on_the_clause_after_the_collection() {
        assert!(is_select_at_version(
            "SELECT * FROM docs AT VERSION 'ckpt' WHERE id = 'd1'"
        ));
        // The phrase inside a literal is data.
        assert!(!is_select_at_version(
            "SELECT * FROM docs WHERE note = 'AT VERSION 3'"
        ));
        // A column named `at` aliased `version` is no clause.
        assert!(!is_select_at_version("SELECT at version FROM docs"));
    }

    #[test]
    fn restore_is_routed_on_the_clause_after_the_collection() {
        assert!(is_restore_set_version(
            "RESTORE docs SET VERSION = 'ckpt' WHERE id = 'd1'"
        ));
        assert!(!is_restore_set_version("RESTORE DATABASE 'set version'"));
    }

    #[test]
    fn set_vector_metadata_is_routed_on_the_clause_after_the_collection() {
        assert!(is_set_vector_metadata(
            "ALTER COLLECTION docs SET VECTOR METADATA ON emb (model = 'm')"
        ));
        assert!(!is_set_vector_metadata(
            "ALTER COLLECTION docs SET (note = 'SET VECTOR METADATA ON x')"
        ));
    }

    #[test]
    fn vector_index_clauses_are_routed_after_the_target() {
        assert_eq!(
            alter_vector_index_clause("ALTER VECTOR INDEX ON docs.emb SEAL"),
            Some(VectorIndexClause::Seal)
        );
        assert_eq!(
            alter_vector_index_clause("ALTER VECTOR INDEX ON docs.emb COMPACT"),
            Some(VectorIndexClause::Compact)
        );
        assert_eq!(
            alter_vector_index_clause("ALTER VECTOR INDEX ON docs.emb SET (ef_search = 64)"),
            Some(VectorIndexClause::Set)
        );
        // A collection named `seal` sets parameters; it does not seal.
        assert_eq!(
            alter_vector_index_clause("ALTER VECTOR INDEX ON seal.emb SET (ef_search = 64)"),
            Some(VectorIndexClause::Set)
        );
        // A named index routes on the clause after its target too.
        assert_eq!(
            alter_vector_index_clause("ALTER VECTOR INDEX idx ON docs SET (m = 32)"),
            Some(VectorIndexClause::Set)
        );
        assert_eq!(
            alter_vector_index_clause("ALTER VECTOR INDEX idx ON docs.emb SEAL"),
            Some(VectorIndexClause::Seal)
        );
        assert_eq!(
            alter_vector_index_clause("ALTER VECTOR INDEX idx SEAL"),
            None
        );
    }

    #[test]
    fn restore_is_forbidden_in_active_or_failed_transactions() {
        let sessions = SessionStore::new();
        let addr = "127.0.0.1:5400".parse().expect("test address");
        sessions.ensure_session(addr);
        let ctx = DmlTxnCtx {
            sessions: &sessions,
            session_id: SessionId::from(&addr),
        };
        assert!(!restore_forbidden_in_transaction(&ctx));
        sessions.begin(addr).expect("begin");
        assert!(restore_forbidden_in_transaction(&ctx));
        sessions.fail_transaction(addr);
        assert!(restore_forbidden_in_transaction(&ctx));
    }
}
