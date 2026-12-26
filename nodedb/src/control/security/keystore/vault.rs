// SPDX-License-Identifier: BUSL-1.1

//! HashiCorp Vault transit-engine key provider.
//!
//! ## Flow
//!
//! At startup NodeDB reads the wrapped DEK ciphertext blob from
//! `ciphertext_blob_path`, then calls:
//!
//! ```text
//! POST {addr}/v1/{mount}/decrypt/{key_name}
//! Body: { "ciphertext": "<vault:v1:...>" }
//! Header: X-Vault-Token: <token>
//! ```
//!
//! The `plaintext` field in the JSON response is base64-encoded 32 bytes.
//!
//! Key rotation calls `rewrap/{key_name}` with the old ciphertext blob and
//! persists the new ciphertext blob to disk before returning the new key.
//!
//! # Security checks
//!
//! Both `token_path` and `ciphertext_blob_path` are passed through
//! [`check_key_file`] before being read. Symlinks, world/group-readable
//! files, and files owned by a different UID are rejected.

use std::path::PathBuf;

use base64::Engine as _;
use tracing::info;
use zeroize::Zeroizing;

use crate::Result;

use super::KeyProvider;
use super::key_file_security::check_key_file;
use crate::control::security::egress::RemoteSources;

/// Cap on one Vault request, connect and read included.
const VAULT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Vault transit-engine key provider.
pub struct VaultKeyProvider {
    pub(super) addr: String,
    pub(super) token_path: PathBuf,
    pub(super) key_name: String,
    pub(super) mount: String,
    pub(super) ciphertext_blob_path: PathBuf,
    /// The outbound egress client of the server's `[egress]` policy.
    client: std::sync::Arc<reqwest::Client>,
}

impl VaultKeyProvider {
    /// A provider for the Vault at `addr`, reached through the outbound
    /// client of `sources`. The address is operator config: one the
    /// `[egress]` policy refuses is an error, so its host must be on the
    /// allow-list.
    pub(super) fn new(
        addr: String,
        token_path: PathBuf,
        key_name: String,
        mount: String,
        ciphertext_blob_path: PathBuf,
        sources: &RemoteSources,
    ) -> Result<Self> {
        sources
            .egress()
            .check_url(&addr)
            .map_err(|e| crate::Error::Config {
                detail: format!(
                    "Vault addr fails the [egress] policy: {e}; put its host on allow_hosts"
                ),
            })?;
        Ok(Self {
            addr,
            token_path,
            key_name,
            mount,
            ciphertext_blob_path,
            client: std::sync::Arc::clone(sources.http()),
        })
    }

    fn read_token(&self) -> Result<String> {
        check_key_file(&self.token_path)?;
        std::fs::read_to_string(&self.token_path)
            .map(|s| s.trim().to_owned())
            .map_err(|e| crate::Error::Encryption {
                detail: format!(
                    "failed to read Vault token from {}: {e}",
                    self.token_path.display()
                ),
            })
    }

    fn read_ciphertext_blob(&self) -> Result<String> {
        check_key_file(&self.ciphertext_blob_path)?;
        std::fs::read_to_string(&self.ciphertext_blob_path)
            .map(|s| s.trim().to_owned())
            .map_err(|e| crate::Error::Encryption {
                detail: format!(
                    "failed to read Vault ciphertext blob from {}: {e}",
                    self.ciphertext_blob_path.display()
                ),
            })
    }

    fn write_ciphertext_blob(&self, ciphertext: &str) -> Result<()> {
        crate::control::cluster::pem_io::replace_file(
            &self.ciphertext_blob_path,
            ciphertext.as_bytes(),
        )
        .map_err(|e| crate::Error::Encryption {
            detail: format!(
                "failed to write Vault ciphertext blob to {}: {e}",
                self.ciphertext_blob_path.display()
            ),
        })
    }

    async fn decrypt_with_vault(&self, ciphertext: &str) -> Result<Zeroizing<[u8; 32]>> {
        let token = self.read_token()?;
        let url = format!(
            "{}/v1/{}/decrypt/{}",
            self.addr.trim_end_matches('/'),
            self.mount,
            self.key_name
        );

        let resp = self
            .client
            .post(&url)
            .header("X-Vault-Token", &token)
            .timeout(VAULT_TIMEOUT)
            .json(&serde_json::json!({ "ciphertext": ciphertext }))
            .send()
            .await
            .map_err(|e| crate::Error::Encryption {
                detail: format!("Vault HTTP request failed: {e}"),
            })?;

        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(crate::Error::Encryption {
                detail: format!("Vault decrypt returned {status}: {body}"),
            });
        }

        let body: serde_json::Value = resp.json().await.map_err(|e| crate::Error::Encryption {
            detail: format!("Vault response JSON parse failed: {e}"),
        })?;

        let plaintext_b64 = body
            .pointer("/data/plaintext")
            .and_then(|v| v.as_str())
            .ok_or_else(|| crate::Error::Encryption {
                detail: "Vault response missing /data/plaintext field".into(),
            })?;

        decode_32_byte_b64(plaintext_b64)
    }

    async fn rewrap_with_vault(&self, old_ciphertext: &str) -> Result<String> {
        let token = self.read_token()?;
        let url = format!(
            "{}/v1/{}/rewrap/{}",
            self.addr.trim_end_matches('/'),
            self.mount,
            self.key_name
        );

        let resp = self
            .client
            .post(&url)
            .header("X-Vault-Token", &token)
            .timeout(VAULT_TIMEOUT)
            .json(&serde_json::json!({ "ciphertext": old_ciphertext }))
            .send()
            .await
            .map_err(|e| crate::Error::Encryption {
                detail: format!("Vault rewrap HTTP request failed: {e}"),
            })?;

        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(crate::Error::Encryption {
                detail: format!("Vault rewrap returned {status}: {body}"),
            });
        }

        let body: serde_json::Value = resp.json().await.map_err(|e| crate::Error::Encryption {
            detail: format!("Vault rewrap response JSON parse failed: {e}"),
        })?;

        body.pointer("/data/ciphertext")
            .and_then(|v| v.as_str())
            .map(|s| s.to_owned())
            .ok_or_else(|| crate::Error::Encryption {
                detail: "Vault rewrap response missing /data/ciphertext field".into(),
            })
    }
}

#[async_trait::async_trait]
impl KeyProvider for VaultKeyProvider {
    async fn unwrap_key(&self) -> Result<Zeroizing<[u8; 32]>> {
        let ciphertext = self.read_ciphertext_blob()?;
        let key = self.decrypt_with_vault(&ciphertext).await?;
        info!(
            mount = %self.mount,
            key_name = %self.key_name,
            "Vault transit key unwrapped successfully"
        );
        Ok(key)
    }

    async fn rotate(&self) -> Result<Zeroizing<[u8; 32]>> {
        let old_ciphertext = self.read_ciphertext_blob()?;

        // Rewrap with Vault (no plaintext leaves Vault during rewrap).
        let new_ciphertext = self.rewrap_with_vault(&old_ciphertext).await?;
        self.write_ciphertext_blob(&new_ciphertext)?;

        // Decrypt the new ciphertext to get the new plaintext key.
        let key = self.decrypt_with_vault(&new_ciphertext).await?;
        info!(
            mount = %self.mount,
            key_name = %self.key_name,
            "Vault transit key rotated successfully"
        );
        Ok(key)
    }
}

fn decode_32_byte_b64(b64: &str) -> Result<Zeroizing<[u8; 32]>> {
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(b64)
        .map_err(|e| crate::Error::Encryption {
            detail: format!("Vault plaintext base64 decode failed: {e}"),
        })?;
    if bytes.len() != 32 {
        return Err(crate::Error::Encryption {
            detail: format!(
                "Vault plaintext must be 32 bytes after base64 decode, got {}",
                bytes.len()
            ),
        });
    }
    let mut key = Zeroizing::new([0u8; 32]);
    key.copy_from_slice(&bytes);
    Ok(key)
}

#[cfg(test)]
#[path = "vault_tests.rs"]
mod tests;
