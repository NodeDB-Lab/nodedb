// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral cluster DDL family: SHOW CLUSTER / SHOW NODES / SHOW
//! NODE / REMOVE NODE, SHOW RAFT GROUPS / SHOW RAFT GROUP / ALTER RAFT
//! GROUP, SHOW MIGRATIONS, REBALANCE, SHOW PEER HEALTH, SHOW RANGES, SHOW
//! ROUTING, SHOW SCHEMA VERSION.

mod health;
mod migration;
mod raft;
mod ranges;
mod rebalance_cmd;
mod restore_points;
mod routing_hint;
mod schema_version;
mod support;
mod topology;

pub use health::show_peer_health;
pub use migration::show_migrations;
pub use raft::{alter_raft_group, show_raft_group, show_raft_groups};
pub use ranges::show_ranges;
pub use rebalance_cmd::rebalance;
pub use restore_points::{create_restore_point, show_restore_points};
pub use routing_hint::show_routing;
pub use schema_version::show_schema_version;
pub use topology::{remove_node, show_cluster, show_node, show_nodes};

pub(crate) use health::SHOW_PEER_HEALTH_COLUMNS;
pub(crate) use migration::SHOW_MIGRATIONS_COLUMNS;
pub(crate) use raft::{SHOW_RAFT_GROUP_COLUMNS, SHOW_RAFT_GROUPS_COLUMNS};
pub(crate) use ranges::SHOW_RANGES_COLUMNS;
pub(crate) use restore_points::RESTORE_POINTS_COLUMNS;
pub(crate) use routing_hint::SHOW_ROUTING_COLUMNS;
pub(crate) use schema_version::SHOW_SCHEMA_VERSION_COLUMNS;
pub(crate) use topology::{SHOW_CLUSTER_COLUMNS, SHOW_NODE_COLUMNS, SHOW_NODES_COLUMNS};
