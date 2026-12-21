// SPDX-License-Identifier: BUSL-1.1

//! Load the WAL key from the source `[encryption]` names: a key file, Vault,
//! or AWS KMS. The WAL key also derives the segment and checkpoint keys.

use std::sync::Arc;

use crate::config::server::EncryptionSettings;
use crate::control::security::egress::{EgressPolicy, RemoteSources};

/// The WAL key `settings` names, read from its file or unwrapped by its
/// key-management service. A Vault request goes through `egress`, the
/// server's `[egress]` policy.
pub async fn load_wal_key(
    settings: &EncryptionSettings,
    egress: Arc<EgressPolicy>,
) -> crate::Result<nodedb_wal::crypto::WalEncryptionKey> {
    let source = settings.source()?;
    let kind = source.kind();
    let sources = RemoteSources::new(egress).map_err(|e| crate::Error::Config {
        detail: format!("[encryption] {kind} key source: outbound HTTP client: {e}"),
    })?;
    let provider = source.into_provider(&sources).await?;
    let key = provider.unwrap_key().await?;
    nodedb_wal::crypto::WalEncryptionKey::from_bytes(&key).map_err(crate::Error::Wal)
}

#[cfg(test)]
#[path = "wal_key_tests.rs"]
mod tests;
