// SPDX-License-Identifier: BUSL-1.1

//! Describe arms of `string_versioning.rs`, in its order.

use crate::control::server::response_shape::types::ColumnSpec;

use super::super::super::{cluster, collection, maintenance, tree_ops, version_history};
use super::super::string_versioning::is_select_at_version;

pub(super) fn describe(sql: &str, upper: &str) -> Option<&'static [ColumnSpec]> {
    if upper.starts_with("SHOW VERSIONS OF ") {
        return Some(version_history::show_versions::SHOW_VERSIONS_COLUMNS);
    }
    if is_select_at_version(sql) {
        return Some(version_history::at_version::SELECT_AT_VERSION_COLUMNS);
    }
    if upper.starts_with("SELECT DIFF(") || upper.starts_with("SELECT DIFF (") {
        return Some(version_history::diff::SELECT_DIFF_COLUMNS);
    }
    if upper.starts_with("SHOW STORAGE ") {
        return Some(maintenance::storage_info::SHOW_STORAGE_COLUMNS);
    }
    if upper == "SHOW COMPACTION STATUS" || upper.starts_with("SHOW COMPACTION STATUS ") {
        return Some(maintenance::storage_info::SHOW_COMPACTION_STATUS_COLUMNS);
    }
    if upper.starts_with("SHOW CLUSTER") {
        return Some(cluster::SHOW_CLUSTER_COLUMNS);
    }
    if upper.starts_with("SHOW RAFT GROUPS") {
        return Some(cluster::SHOW_RAFT_GROUPS_COLUMNS);
    }
    if upper.starts_with("SHOW RAFT GROUP ") {
        return Some(cluster::SHOW_RAFT_GROUP_COLUMNS);
    }
    if upper.starts_with("SHOW MIGRATIONS") {
        return Some(cluster::SHOW_MIGRATIONS_COLUMNS);
    }
    if upper.starts_with("SHOW PEER HEALTH") {
        return Some(cluster::SHOW_PEER_HEALTH_COLUMNS);
    }
    if upper.starts_with("SHOW NODES") {
        return Some(cluster::SHOW_NODES_COLUMNS);
    }
    if upper.starts_with("SHOW NODE ") {
        return Some(cluster::SHOW_NODE_COLUMNS);
    }
    if upper.starts_with("SHOW RANGES") {
        return Some(cluster::SHOW_RANGES_COLUMNS);
    }
    if upper.starts_with("SHOW ROUTING") {
        return Some(cluster::SHOW_ROUTING_COLUMNS);
    }
    if upper.starts_with("SHOW SCHEMA VERSION") {
        return Some(cluster::SHOW_SCHEMA_VERSION_COLUMNS);
    }
    if upper.starts_with("SHOW RESTORE POINTS") {
        return Some(cluster::RESTORE_POINTS_COLUMNS);
    }
    if upper.starts_with("SHOW VECTOR INDEX ") {
        return Some(maintenance::vector_index::SHOW_VECTOR_INDEX_COLUMNS);
    }
    if upper.starts_with("SHOW VECTOR MODELS") {
        return Some(collection::vector_metadata::SHOW_VECTOR_MODELS_COLUMNS);
    }
    if upper.starts_with("SELECT VECTOR_METADATA(") || upper.starts_with("SELECT VECTOR_METADATA (")
    {
        return Some(collection::vector_metadata::VECTOR_METADATA_QUERY_COLUMNS);
    }
    if upper.starts_with("CREATE GRAPH INDEX ") {
        return Some(tree_ops::create_index::CREATE_GRAPH_INDEX_COLUMNS);
    }
    if upper.starts_with("SELECT TREE_SUM") || upper.starts_with("TREE_SUM") {
        return Some(tree_ops::sum::TREE_SUM_COLUMNS);
    }
    if upper.starts_with("SELECT TREE_CHILDREN") || upper.starts_with("TREE_CHILDREN") {
        return Some(tree_ops::children::TREE_CHILDREN_COLUMNS);
    }
    None
}
