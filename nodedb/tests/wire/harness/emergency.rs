// SPDX-License-Identifier: BUSL-1.1

//! `[emergency]` startup constructors on [`TestServer`].

use super::config_toml::{AuthMode, TuningOverrides};
use super::process;
use super::types::{TestDataDir, TestServer};

impl TestServer {
    /// Spawn a single-core server whose config carries an `[emergency]` table
    /// made of `body`, TOML key lines such as `break_glass_key_file = "..."`.
    pub async fn start_with_emergency(body: &str) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let spawned = process::spawn(
            dir.path(),
            AuthMode::Trust,
            TuningOverrides::emergency(body.to_string()),
            1,
        );
        Self::connect_and_build(spawned, dir, AuthMode::Trust).await
    }

    /// Reopen `dir` with the `[emergency]` table a server started by
    /// [`Self::start_with_emergency`] used.
    pub async fn open_on_path_with_emergency(
        dir: TestDataDir,
        body: &str,
    ) -> (Self, TestDataDir) {
        let spawned = process::spawn(
            dir.path(),
            AuthMode::Trust,
            TuningOverrides::emergency(body.to_string()),
            1,
        );
        let placeholder = tempfile::tempdir().expect("placeholder tempdir");
        let server = Self::connect_and_build(spawned, placeholder, AuthMode::Trust).await;
        (server, dir)
    }

    /// The base URL of the HTTP listener.
    pub fn http_url(&self) -> String {
        format!("http://127.0.0.1:{}", self.http_port)
    }
}
