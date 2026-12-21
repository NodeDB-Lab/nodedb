// SPDX-License-Identifier: BUSL-1.1

//! Flags of `nodedb restore`.

use std::path::PathBuf;

use super::error::RestoreError;
use crate::ctl::args::parse_flags;
use crate::storage::snapshot_restore::parse_utc_timestamp;

const FLAGS: &[&str] = &[
    "config",
    "target-time",
    "target-lsn",
    "restore-point",
    "cluster",
    "incarnation",
    "dry-run",
];

/// The point a restore rewinds to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RestoreTarget {
    /// Every record at or below this LSN.
    Lsn(u64),
    /// Every record committed at or before this instant.
    Time {
        /// The operator's text, echoed in the plan.
        input: String,
        micros: u64,
    },
}

/// What a restore rewinds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RestoreScope {
    /// This node alone, to a point of its own WAL.
    Node(RestoreTarget),
    /// This node's part of a cluster restore to the restore point with this
    /// id. Every node of the cluster restores to it.
    Cluster { restore_point: u64 },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreArgs {
    pub config: PathBuf,
    pub scope: RestoreScope,
    /// The node life to restore. Required only when several hold bases.
    pub incarnation: Option<String>,
    pub dry_run: bool,
}

/// Parse the flags after `restore`.
pub fn parse_restore_args(tail: &[String]) -> Result<RestoreArgs, RestoreError> {
    let flags = parse_flags(tail).map_err(|detail| RestoreError::Usage { detail })?;
    if let Some(unknown) = flags.keys().find(|k| !FLAGS.contains(&k.as_str())) {
        return Err(usage(format!("restore does not take --{unknown}")));
    }
    let value = |name: &str| -> Result<Option<String>, RestoreError> {
        match flags.get(name) {
            Some(v) if v.is_empty() => Err(usage(format!("--{name} needs a value"))),
            Some(v) => Ok(Some(v.clone())),
            None => Ok(None),
        }
    };

    let config = value("config")?
        .map(PathBuf::from)
        .ok_or_else(|| usage("restore requires --config <path>".into()))?;
    let scope = match (
        value("target-time")?,
        value("target-lsn")?,
        value("restore-point")?,
    ) {
        (Some(input), None, None) => {
            let micros = parse_utc_timestamp(&input)?;
            RestoreScope::Node(RestoreTarget::Time { input, micros })
        }
        (None, Some(raw), None) => {
            RestoreScope::Node(RestoreTarget::Lsn(raw.parse().map_err(|_| {
                usage(format!(
                    "--target-lsn must be an unsigned integer, got {raw}"
                ))
            })?))
        }
        (None, None, Some(raw)) => RestoreScope::Cluster {
            restore_point: raw.parse().map_err(|_| {
                usage(format!(
                    "--restore-point must be an unsigned integer, got {raw}"
                ))
            })?,
        },
        _ => {
            return Err(usage(
                "restore requires exactly one of --target-time <RFC3339|epoch>, \
                 --target-lsn <N> and --cluster --restore-point <id>"
                    .into(),
            ));
        }
    };
    let cluster = switch(&flags, "cluster")?;
    match (&scope, cluster) {
        (RestoreScope::Cluster { .. }, false) => {
            return Err(usage(
                "--restore-point restores every node of a cluster; pass --cluster with it".into(),
            ));
        }
        (RestoreScope::Node(_), true) => {
            return Err(usage(
                "--cluster restores to a cluster restore point; pass --restore-point <id>".into(),
            ));
        }
        _ => {}
    }
    let dry_run = switch(&flags, "dry-run")?;
    Ok(RestoreArgs {
        config,
        scope,
        incarnation: value("incarnation")?,
        dry_run,
    })
}

/// A flag that takes no value.
fn switch(
    flags: &std::collections::HashMap<String, String>,
    name: &str,
) -> Result<bool, RestoreError> {
    match flags.get(name) {
        None => Ok(false),
        Some(v) if v.is_empty() => Ok(true),
        Some(v) => Err(usage(format!("--{name} takes no value, got {v}"))),
    }
}

fn usage(detail: String) -> RestoreError {
    RestoreError::Usage { detail }
}

#[cfg(test)]
#[path = "args_tests.rs"]
mod tests;
