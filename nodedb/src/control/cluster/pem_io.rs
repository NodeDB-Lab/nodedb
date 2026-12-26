// SPDX-License-Identifier: BUSL-1.1

//! PEM encoding + file-system writes shared between `tls::resolve_credentials`
//! (bootstrap path) and `ctl::regen_certs` (operator reissue).
//!
//! Every helper returns `std::io::Result<()>` — callers wrap into
//! their domain error type. Keeping the IO type crate-neutral means
//! the shared helpers don't take a dependency on `crate::Error`.

use std::fs;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

/// PEM-encode a DER blob under the given label. The output uses the
/// canonical 64-char line wrapping (matches `openssl` output).
pub fn pem_encode(label: &str, der: &[u8]) -> String {
    use base64::Engine;
    let b64 = base64::engine::general_purpose::STANDARD.encode(der);
    let mut out = String::with_capacity(b64.len() + 64);
    out.push_str("-----BEGIN ");
    out.push_str(label);
    out.push_str("-----\n");
    for chunk in b64.as_bytes().chunks(64) {
        out.push_str(std::str::from_utf8(chunk).expect("base64 is ascii"));
        out.push('\n');
    }
    out.push_str("-----END ");
    out.push_str(label);
    out.push_str("-----\n");
    out
}

/// Write a DER certificate as the PEM-encoded `CERTIFICATE` file `name` inside
/// `dir`.
///
/// The write is durable: bytes go to a sibling tmp file that is fsynced
/// before being renamed over the final name, and the parent directory is
/// fsynced after the rename. A power loss that interrupts the write leaves
/// either the old cert intact or the new cert fully present — never a zero-byte
/// file.
pub fn write_pem_cert(dir: &Path, name: &str, der: &[u8]) -> io::Result<()> {
    let pem = pem_encode("CERTIFICATE", der);
    nodedb_wal::segment::atomic_write_fsync(dir, name, pem.as_bytes()).map_err(io::Error::other)
}

/// Write a DER private key as the PEM-encoded `PRIVATE KEY` file `name` inside
/// `dir` and tighten the file mode to 0600 (no-op on non-Unix). Same durability
/// semantics as `write_pem_cert`.
pub fn write_pem_private_key(dir: &Path, name: &str, der: &[u8]) -> io::Result<()> {
    let pem = pem_encode("PRIVATE KEY", der);
    write_owner_only(dir, name, pem.as_bytes())
}

/// Replace the file at `path` atomically with an owner-only file. A symlink
/// at `path` stays, and the file it names is replaced.
pub(crate) fn replace_file(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let resolved = match fs::canonicalize(path) {
        Ok(target) => target,
        // A symlink to a file that does not exist yet still names it.
        Err(error) if error.kind() == io::ErrorKind::NotFound => match fs::read_link(path) {
            Ok(target) => path.parent().unwrap_or(Path::new("")).join(target),
            Err(_) => path.to_path_buf(),
        },
        Err(error) => return Err(error),
    };
    let path = resolved.as_path();
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "path names no file"))?;
    let dir = match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };
    write_owner_only(dir, name, bytes)
}

/// Atomically write `dir/name` so no version of the file is ever readable by
/// another user: the temporary file is created with mode 0600.
fn write_owner_only(dir: &Path, name: &str, bytes: &[u8]) -> io::Result<()> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    // Two writers of one name each rename their own complete file.
    let tmp = dir.join(format!(
        ".{name}.{}.{}.key.tmp",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let written = create_owner_only(&tmp, bytes).and_then(|()| fs::rename(&tmp, dir.join(name)));
    if let Err(error) = written {
        // Best effort: the write already failed with the error to report.
        let _ = fs::remove_file(&tmp);
        return Err(error);
    }
    nodedb_wal::segment::fsync_directory(dir).map_err(io::Error::other)
}

/// Create `path`, readable by its owner only, with durable `bytes`.
fn create_owner_only(path: &Path, bytes: &[u8]) -> io::Result<()> {
    use std::io::Write;
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path)?;
    file.write_all(bytes)?;
    file.sync_all()
}

/// Tighten a file's permissions to 0600. No-op on non-Unix (Windows
/// ACL enforcement is out of scope for L.5).
pub fn set_private_key_perms(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
    Ok(())
}

#[cfg(test)]
#[path = "pem_io_tests.rs"]
mod tests;
