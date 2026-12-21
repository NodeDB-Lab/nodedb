// SPDX-License-Identifier: BUSL-1.1

use pgwire::api::auth::DefaultServerParameterProvider;

/// Server parameter provider used by BOTH the trust and SCRAM startup paths.
///
/// Wraps pgwire's `DefaultServerParameterProvider` (which carries a fixed set
/// of parameters and has no `server_version_num`) and augments it with
/// `server_version_num` so PostgreSQL clients that inspect the numeric server
/// version at connect time (e.g. drivers gating feature use on it) receive it
/// in the startup `ParameterStatus` burst. `server_version` starts with the
/// compatible PostgreSQL version so libpq can parse it, followed by NodeDB's
/// build identity.
#[derive(Debug)]
pub(crate) struct NodeDbParameterProvider {
    inner: DefaultServerParameterProvider,
}

impl NodeDbParameterProvider {
    fn new() -> Self {
        let mut inner = DefaultServerParameterProvider::default();
        inner.server_version =
            nodedb_types::pg_compat::server_version_string(crate::version::VERSION);
        Self { inner }
    }
}

impl pgwire::api::auth::ServerParameterProvider for NodeDbParameterProvider {
    fn server_parameters<C>(&self, client: &C) -> Option<std::collections::HashMap<String, String>>
    where
        C: pgwire::api::ClientInfo,
    {
        let mut params = self.inner.server_parameters(client)?;
        params.insert(
            "server_version_num".to_owned(),
            nodedb_types::pg_compat::PG_COMPAT_VERSION_NUM.to_owned(),
        );
        Some(params)
    }
}

pub(super) fn nodedb_parameter_provider() -> NodeDbParameterProvider {
    NodeDbParameterProvider::new()
}

#[cfg(test)]
#[path = "provider_tests.rs"]
mod tests;
