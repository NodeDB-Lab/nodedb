// SPDX-License-Identifier: BUSL-1.1

//! Shared key-file security checks applied before any key material is read.
//!
//! All key-file loaders (File provider, Vault token/ciphertext, AWS KMS
//! ciphertext, WAL master-key) call [`check_key_file`] before opening
//! the file. The function enforces:
//!
//! - **No symlinks** — symlinks are an attack surface (path traversal /
//!   TOCTOU). The check uses `symlink_metadata` so it inspects the link
//!   itself, not its target.
//! - **Regular file** — devices, FIFOs, and directories are rejected.
//! - **Unix mode bits** — any group or world access bit (`mode & 0o077`)
//!   is rejected. Key files must be `0o400` or `0o600`.
//! - **Owner UID** — the file's owner must match the current process UID.
//!   A key file owned by a different user is a misconfiguration.
//!
//! On Windows the permission and owner checks are skipped (Windows uses
//! ACLs, not POSIX mode bits; enforcing a specific ACL shape here would
//! require the `windows-acl` or `winapi` crate, which is out of scope).
//! The symlink check still applies on Windows.

use std::path::Path;

use crate::Result;

/// Verify that `path` is safe to use as a key file.
///
/// Checks (Unix): not a symlink, regular file, mode `& 0o077 == 0`, owner == process UID.
/// Checks (Windows): not a symlink, regular file (no mode/owner checks).
///
/// Returns `Err(Error::Encryption { … })` on any violation; `Ok(())` otherwise.
pub(crate) fn check_key_file(path: &Path) -> Result<()> {
    // --- symlink check (all platforms) -----------------------------------
    // Use `symlink_metadata` so we inspect the link entry itself, not its
    // target. This is the only metadata call that is accurate for symlinks.
    let symlink_meta = std::fs::symlink_metadata(path).map_err(|e| crate::Error::Encryption {
        detail: format!("cannot stat key file {}: {e}", path.display()),
    })?;

    if symlink_meta.file_type().is_symlink() {
        return Err(crate::Error::Encryption {
            detail: format!(
                "key file {} is a symlink, which is not permitted (path traversal / TOCTOU risk)",
                path.display()
            ),
        });
    }

    if !symlink_meta.is_file() {
        return Err(crate::Error::Encryption {
            detail: format!(
                "key file {} is not a regular file (file type: {:?})",
                path.display(),
                symlink_meta.file_type()
            ),
        });
    }

    // --- Unix-only: mode bits + owner UID --------------------------------
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;

        let mode = symlink_meta.mode();
        // Reject if any group or world bit is set.
        if mode & 0o077 != 0 {
            return Err(crate::Error::Encryption {
                detail: format!(
                    "key file {} has insecure permissions: 0o{:03o} \
                     (must be 0o400 or 0o600 — no group or world access)",
                    path.display(),
                    mode & 0o777,
                ),
            });
        }

        // Reject if the file is owned by a different user.
        let file_uid = symlink_meta.uid();
        // SAFETY: geteuid() is always safe to call; it has no preconditions.
        let process_uid = unsafe { libc::geteuid() };
        if file_uid != process_uid {
            return Err(crate::Error::Encryption {
                detail: format!(
                    "key file {} is owned by UID {} but the process runs as UID {} \
                     — key files must be owned by the server process user",
                    path.display(),
                    file_uid,
                    process_uid,
                ),
            });
        }
    }

    // On Windows: ACL-based permission enforcement is not implemented.
    // Windows filesystems use Access Control Lists (not POSIX mode bits),
    // and adding a correct ACL check requires the windows-acl or winapi crate,
    // which is not a current workspace dependency. Operators running NodeDB on
    // Windows must ensure key files are ACL-restricted manually.
    //
    // The symlink check above still applies on all platforms.

    Ok(())
}

#[cfg(test)]
#[path = "key_file_security_tests.rs"]
mod tests;
