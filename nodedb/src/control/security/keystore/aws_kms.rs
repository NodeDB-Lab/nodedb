// SPDX-License-Identifier: BUSL-1.1

//! AWS KMS key provider.
//!
//! ## Flow
//!
//! On first init the operator encrypts the plaintext DEK:
//! ```bash
//! aws kms encrypt --key-id <key_id> --plaintext fileb://<32-byte-file> \
//!   --query CiphertextBlob --output text | base64 -d > .wal-key.ciphertext
//! ```
//!
//! At startup NodeDB reads the ciphertext blob from `ciphertext_blob_path`,
//! calls KMS `Decrypt`, and holds the plaintext 32-byte key in mlocked memory.
//!
//! AWS credentials are resolved via the standard chain:
//! - `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` env vars
//! - `~/.aws/credentials` file
//! - EC2/ECS instance metadata
//! - IAM role attached to the instance
//!
//! Key rotation: generate a new random 32-byte DEK, call KMS `Encrypt` to
//! produce a new ciphertext blob, persist it to disk, then return the new key.
//!
//! # Security checks
//!
//! `ciphertext_blob_path` is passed through [`check_key_file`] before being
//! read. Symlinks, world/group-readable files, and files owned by a different
//! UID are rejected.

use std::path::PathBuf;

use aws_sdk_kms::Client as KmsClient;
use aws_sdk_kms::primitives::Blob;
use tracing::info;
use zeroize::Zeroizing;

use crate::Result;

use super::KeyProvider;
use super::key_file_security::check_key_file;

/// AWS KMS key provider.
pub struct AwsKmsProvider {
    key_id: String,
    ciphertext_blob_path: PathBuf,
    client: KmsClient,
}

impl AwsKmsProvider {
    /// Create a new provider. Resolves AWS credentials via the standard chain.
    pub async fn new(
        key_id: String,
        region: String,
        ciphertext_blob_path: PathBuf,
    ) -> Result<Self> {
        let config = aws_config::defaults(aws_config::BehaviorVersion::latest())
            .region(aws_sdk_kms::config::Region::new(region))
            .load()
            .await;
        let client = KmsClient::new(&config);
        Ok(Self {
            key_id,
            ciphertext_blob_path,
            client,
        })
    }

    fn read_ciphertext_blob(&self) -> Result<Vec<u8>> {
        check_key_file(&self.ciphertext_blob_path)?;
        std::fs::read(&self.ciphertext_blob_path).map_err(|e| crate::Error::Encryption {
            detail: format!(
                "failed to read KMS ciphertext blob from {}: {e}",
                self.ciphertext_blob_path.display()
            ),
        })
    }

    fn write_ciphertext_blob(&self, blob: &[u8]) -> Result<()> {
        crate::control::cluster::pem_io::replace_file(&self.ciphertext_blob_path, blob).map_err(
            |e| crate::Error::Encryption {
                detail: format!(
                    "failed to write KMS ciphertext blob to {}: {e}",
                    self.ciphertext_blob_path.display()
                ),
            },
        )
    }
}

#[async_trait::async_trait]
impl KeyProvider for AwsKmsProvider {
    async fn unwrap_key(&self) -> Result<Zeroizing<[u8; 32]>> {
        let ciphertext = self.read_ciphertext_blob()?;

        let resp = self
            .client
            .decrypt()
            .key_id(&self.key_id)
            .ciphertext_blob(Blob::new(ciphertext))
            .send()
            .await
            .map_err(|e| crate::Error::Encryption {
                detail: format!("AWS KMS Decrypt failed: {e}"),
            })?;

        let plaintext_blob = resp.plaintext.ok_or_else(|| crate::Error::Encryption {
            detail: "AWS KMS Decrypt returned no plaintext".into(),
        })?;

        let bytes = plaintext_blob.into_inner();
        if bytes.len() != 32 {
            return Err(crate::Error::Encryption {
                detail: format!(
                    "AWS KMS Decrypt returned {} bytes, expected 32",
                    bytes.len()
                ),
            });
        }

        let mut key = Zeroizing::new([0u8; 32]);
        key.copy_from_slice(&bytes);
        info!(
            key_id = %self.key_id,
            "AWS KMS key decrypted successfully"
        );
        Ok(key)
    }

    async fn rotate(&self) -> Result<Zeroizing<[u8; 32]>> {
        // Generate a new random 32-byte DEK.
        let mut new_dek = Zeroizing::new([0u8; 32]);
        getrandom::fill(new_dek.as_mut()).map_err(|e| crate::Error::Encryption {
            detail: format!("failed to generate new DEK for KMS rotation: {e}"),
        })?;

        // Encrypt the new DEK with KMS.
        let resp = self
            .client
            .encrypt()
            .key_id(&self.key_id)
            .plaintext(Blob::new(new_dek.as_slice().to_vec()))
            .send()
            .await
            .map_err(|e| crate::Error::Encryption {
                detail: format!("AWS KMS Encrypt failed during rotation: {e}"),
            })?;

        let ciphertext_blob = resp
            .ciphertext_blob
            .ok_or_else(|| crate::Error::Encryption {
                detail: "AWS KMS Encrypt returned no ciphertext blob".into(),
            })?;

        // Persist the new ciphertext blob before returning the key.
        self.write_ciphertext_blob(ciphertext_blob.as_ref())?;
        info!(
            key_id = %self.key_id,
            "AWS KMS key rotated successfully"
        );
        Ok(new_dek)
    }
}

#[cfg(test)]
#[path = "aws_kms_tests.rs"]
mod tests;
