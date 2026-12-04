// SPDX-License-Identifier: BUSL-1.1

//! `[auth] ddl_authorization` startup constructor on [`TestServer`].

use super::config_toml::{AuthMode, TuningOverrides};
use super::process;
use super::types::TestServer;

impl TestServer {
    /// Spawn a single-core server with `[auth] ddl_authorization` set to
    /// `mode` (`"open"`, `"tenant_admin"`, `"permission"`, `"owner"`, or
    /// `"mix"`), so a test can exercise a DDL permission check.
    pub async fn start_with_ddl_authorization(mode: &'static str) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let spawned = process::spawn(
            dir.path(),
            AuthMode::Trust,
            TuningOverrides::ddl_authorization(mode),
            1,
        );
        Self::connect_and_build(spawned, dir, AuthMode::Trust).await
    }

    /// Spawn a single-core server with `[server.sql] txn_wrapper_stateless`
    /// explicitly set to `enabled`.
    pub async fn start_with_txn_wrapper_stateless(enabled: bool) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let spawned = process::spawn(
            dir.path(),
            AuthMode::Trust,
            TuningOverrides {
                txn_wrapper_stateless: Some(enabled),
                ..TuningOverrides::default()
            },
            1,
        );
        Self::connect_and_build(spawned, dir, AuthMode::Trust).await
    }
}
