// SPDX-License-Identifier: BUSL-1.1

//! `NODEDB_NODE_ID` / `NODEDB_SEED_NODES` / `NODEDB_SWIM_LISTEN` /
//! `NODEDB_JOIN_RETRY_MAX_ATTEMPTS` / `NODEDB_JOIN_RETRY_MAX_BACKOFF_SECS`
//! overrides.
//!
//! Every row here needs a `[cluster]` section already in the loaded config.
//! The process cannot invent a cluster identity for itself.

use crate::config::server::ServerConfig;

use super::super::parse::{parse_socket_addr, parse_u32_positive, parse_u64_positive};
use super::super::seed_nodes::parse_seed_nodes;
use super::super::table::EnvRow;

const NO_CLUSTER: &str = "a [cluster] section in the config file";

fn apply_node_id(config: &mut ServerConfig, raw: &str) -> Result<(), &'static str> {
    let node_id = raw.trim().parse::<u64>().map_err(|_| "a u64 node id")?;
    let cluster = config.cluster.as_mut().ok_or(NO_CLUSTER)?;
    cluster.node_id = node_id;
    Ok(())
}

fn apply_seed_nodes(config: &mut ServerConfig, raw: &str) -> Result<(), &'static str> {
    let addrs = parse_seed_nodes(raw)?;
    let cluster = config.cluster.as_mut().ok_or(NO_CLUSTER)?;
    cluster.seed_nodes = addrs;
    Ok(())
}

fn apply_swim_listen(config: &mut ServerConfig, raw: &str) -> Result<(), &'static str> {
    let addr = parse_socket_addr(raw, "a UDP socket address such as 10.0.0.1:9401")?;
    let cluster = config.cluster.as_mut().ok_or(NO_CLUSTER)?;
    cluster.swim_listen = Some(addr);
    Ok(())
}

fn apply_join_retry_max_attempts(config: &mut ServerConfig, raw: &str) -> Result<(), &'static str> {
    let attempts = parse_u32_positive(raw)?;
    let cluster = config.cluster.as_mut().ok_or(NO_CLUSTER)?;
    cluster.join_retry_max_attempts = attempts;
    Ok(())
}

fn apply_join_retry_max_backoff_secs(
    config: &mut ServerConfig,
    raw: &str,
) -> Result<(), &'static str> {
    let secs = parse_u64_positive(raw)?;
    let cluster = config.cluster.as_mut().ok_or(NO_CLUSTER)?;
    cluster.join_retry_max_backoff_secs = secs;
    Ok(())
}

pub(in super::super) const ROWS: &[EnvRow] = &[
    EnvRow {
        name: "NODEDB_NODE_ID",
        apply: apply_node_id,
        redact: false,
    },
    EnvRow {
        name: "NODEDB_SEED_NODES",
        apply: apply_seed_nodes,
        redact: false,
    },
    EnvRow {
        name: "NODEDB_SWIM_LISTEN",
        apply: apply_swim_listen,
        redact: false,
    },
    EnvRow {
        name: "NODEDB_JOIN_RETRY_MAX_ATTEMPTS",
        apply: apply_join_retry_max_attempts,
        redact: false,
    },
    EnvRow {
        name: "NODEDB_JOIN_RETRY_MAX_BACKOFF_SECS",
        apply: apply_join_retry_max_backoff_secs,
        redact: false,
    },
];

#[cfg(test)]
#[path = "cluster_tests.rs"]
mod tests;
