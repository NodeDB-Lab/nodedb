// SPDX-License-Identifier: BUSL-1.1

//! `[server.sql]` section: switches for transaction control inside one
//! request of several statements.
//!
//! Each switch is on when not set. Only an explicit `false` turns a policy
//! off. A missing `[server.sql]` section leaves every policy on.

use serde::{Deserialize, Serialize};

/// Transaction-control policies for a request of several statements.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SqlSection {
    /// HTTP `/v1/query`, NDJSON `/v1/query/stream` and WebSocket RPC accept
    /// a `BEGIN` and a `COMMIT` or `ROLLBACK` that wrap the whole request.
    /// Off, such a request answers SQLSTATE 0A000. Default `true`.
    #[serde(default = "default_true")]
    pub txn_wrapper_stateless: bool,
}

impl Default for SqlSection {
    fn default() -> Self {
        Self {
            txn_wrapper_stateless: true,
        }
    }
}

/// A bare `#[serde(default)]` gives `false` and turns the policy off.
fn default_true() -> bool {
    true
}

#[cfg(test)]
#[path = "sql_tests.rs"]
mod tests;
