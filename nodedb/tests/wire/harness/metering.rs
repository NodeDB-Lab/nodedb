// SPDX-License-Identifier: BUSL-1.1

//! `[auth.metering]` startup constructor on [`TestServer`].

use super::config_toml::{AuthMode, TuningOverrides};
use super::process;
use super::types::TestServer;

impl TestServer {
    /// [`Self::start_multicores`] with usage metering on.
    pub async fn start_multicores_metered(cores: usize) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let spawned = process::spawn(
            dir.path(),
            AuthMode::Trust,
            TuningOverrides::metering(),
            cores,
        );
        Self::connect_and_build(spawned, dir, AuthMode::Trust).await
    }
}
