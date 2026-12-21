// SPDX-License-Identifier: BUSL-1.1

//! NodeDB version and compatibility information.
//!
//! Follows semver: MAJOR.MINOR.PATCH.
//! - MAJOR changes MAY break wire/disk compatibility.
//! - MINOR changes MUST be backward compatible within the same MAJOR.

/// Current NodeDB version.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Short git commit hash baked in at build time.
pub const GIT_COMMIT: &str = env!("NODEDB_GIT_COMMIT");

/// Build date in `YYYY-MM-DD` format.
pub const BUILD_DATE: &str = env!("NODEDB_BUILD_DATE");

/// Build profile: `"debug"` or `"release"`.
pub const BUILD_PROFILE: &str = env!("NODEDB_BUILD_PROFILE");

/// Rust toolchain version string (e.g. `"rustc 1.94.0 (…)"`).
pub const RUST_VERSION: &str = env!("NODEDB_RUST_VERSION");

/// Wire format version. Re-exported from `nodedb_types::wire_version`,
/// which is the single source of truth shared with `nodedb-cluster`
/// and any other crate that stamps or interprets the value.
///
/// Readers MUST reject messages with wire_version != their own.
pub use nodedb_types::wire_version::{MIN_WIRE_FORMAT_VERSION, WIRE_FORMAT_VERSION};

/// This build's exact identity. Re-exported from `nodedb_types::wire_version`
/// so `nodedb` and `nodedb-cluster` read the identical value — never a
/// crate-local recomputation that drifts.
pub use nodedb_types::wire_version::WIRE_BUILD_ID;

/// Returns a comma-separated list of always-on observability capabilities
/// compiled into this build.
pub fn features_str() -> &'static str {
    "promql,otel,grafana,kafka"
}

/// Returns the hostname of the current machine.
///
/// Uses `libc::gethostname`. Returns `"unknown"` on any error (buffer too small,
/// non-UTF-8, or syscall failure). Never panics.
pub fn hostname() -> String {
    // POSIX guarantees HOST_NAME_MAX + 1 bytes is sufficient (typically 256).
    // We use 256 to be safe across all platforms.
    let mut buf = vec![0u8; 256];
    let result = unsafe { libc::gethostname(buf.as_mut_ptr() as *mut libc::c_char, buf.len()) };
    if result != 0 {
        return "unknown".to_owned();
    }
    // Find the null terminator.
    let nul_pos = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
    String::from_utf8(buf[..nul_pos].to_vec()).unwrap_or_else(|_| "unknown".to_owned())
}

/// Returns the startup banner string.
///
/// All 11 fields are embedded so callers can assert or display a single value.
/// Intended for both `eprintln!` at server boot and unit tests.
pub fn format_banner(
    pgwire_port: u16,
    http_port: u16,
    native_port: u16,
    cluster_mode: &str,
    data_dir: &str,
    auth_mode: &str,
) -> String {
    let pid = std::process::id();
    let host = hostname();
    let mut out = String::with_capacity(512);
    out.push('\n');
    out.push_str(&format!("  NodeDB v{VERSION}\n"));
    out.push_str("  ─────────────────────────────────────\n");
    out.push_str(&format!("  git_commit          : {GIT_COMMIT}\n"));
    out.push_str(&format!("  build_date          : {BUILD_DATE}\n"));
    out.push_str(&format!("  build_profile       : {BUILD_PROFILE}\n"));
    out.push_str(&format!("  rust_version        : {RUST_VERSION}\n"));
    out.push_str(&format!("  wire_format_version : {WIRE_FORMAT_VERSION}\n"));
    out.push_str("  ─────────────────────────────────────\n");
    out.push_str(&format!("  hostname            : {host}\n"));
    out.push_str(&format!("  pid                 : {pid}\n"));
    out.push_str(&format!("  pgwire_port         : {pgwire_port}\n"));
    out.push_str(&format!("  http_port           : {http_port}\n"));
    out.push_str(&format!("  native_port         : {native_port}\n"));
    out.push_str(&format!("  cluster_mode        : {cluster_mode}\n"));
    out.push_str(&format!("  data_dir            : {data_dir}\n"));
    out.push_str(&format!("  auth_mode           : {auth_mode}\n"));
    out.push_str("\n  Press Ctrl+C to stop.\n");
    out
}

/// Check if a remote node's wire version is compatible.
///
/// Returns `Ok(())` if compatible, `Err(reason)` if not.
pub fn check_wire_compatibility(remote_version: u16) -> crate::Result<()> {
    if remote_version > WIRE_FORMAT_VERSION {
        return Err(crate::Error::VersionCompat {
            detail: format!(
                "remote wire version {remote_version} is newer than local {WIRE_FORMAT_VERSION}; upgrade this node"
            ),
        });
    }
    if remote_version < MIN_WIRE_FORMAT_VERSION {
        return Err(crate::Error::VersionCompat {
            detail: format!(
                "remote wire version {remote_version} is too old (minimum {MIN_WIRE_FORMAT_VERSION}); upgrade the remote node"
            ),
        });
    }
    Ok(())
}

#[cfg(test)]
#[path = "version_tests.rs"]
mod tests;
