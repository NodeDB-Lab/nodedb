// SPDX-License-Identifier: BUSL-1.1

//! `File` key provider — load a raw 32-byte key from a local file.
//!
//! The simplest backend: the file must contain exactly 32 bytes.
//! Suitable for development or environments where an external secrets manager
//! delivers the key file (e.g. a Kubernetes Secret mounted as a file).
//!
//! # Security checks
//!
//! Before reading any bytes the loader calls [`check_key_file`]:
//! - Symlinks are rejected (TOCTOU / path-traversal risk).
//! - Non-regular files are rejected.
//! - On Unix: group- or world-readable files (`mode & 0o077 != 0`) are rejected.
//! - On Unix: files not owned by the current process UID are rejected.

use std::path::PathBuf;

use zeroize::Zeroizing;

use crate::Result;

use super::KeyProvider;
use super::key_file_security::check_key_file;

/// Loads the plaintext 32-byte key from a local file.
pub struct FileKeyProvider {
    pub(super) key_path: PathBuf,
}

#[async_trait::async_trait]
impl KeyProvider for FileKeyProvider {
    async fn unwrap_key(&self) -> Result<Zeroizing<[u8; 32]>> {
        load_key_file(&self.key_path)
    }

    async fn rotate(&self) -> Result<Zeroizing<[u8; 32]>> {
        // Rotation for file backend means the file has been updated externally;
        // re-read it.
        load_key_file(&self.key_path)
    }
}

fn load_key_file(path: &std::path::Path) -> Result<Zeroizing<[u8; 32]>> {
    check_key_file(path)?;

    let bytes = std::fs::read(path).map_err(|e| crate::Error::Encryption {
        detail: format!("failed to read key file {}: {e}", path.display()),
    })?;
    if bytes.len() != 32 {
        return Err(crate::Error::Encryption {
            detail: format!(
                "key file {} must contain exactly 32 bytes, got {}",
                path.display(),
                bytes.len()
            ),
        });
    }
    let mut key = Zeroizing::new([0u8; 32]);
    key.copy_from_slice(&bytes);
    Ok(key)
}

#[cfg(test)]
#[path = "file_tests.rs"]
mod tests;
