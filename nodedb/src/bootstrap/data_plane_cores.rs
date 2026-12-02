// SPDX-License-Identifier: BUSL-1.1

//! Persistent core-count guard for Origin's Data Plane.
//!
//! Each core owns per-core stores (`sparse/core-<id>.redb`, `graph/core-<id>.redb`,
//! `array/core-<id>/`, and engine checkpoints) sharded by `core_id` and
//! `num_cores`. Changing `data_plane_cores` on an existing `data_dir` strands
//! or misroutes existing partitions, so boot records the core count on first
//! initialization and refuses mismatched restarts.

use std::collections::BTreeSet;
use std::path::Path;

/// Marker file under `data_dir` recording the configured Data Plane core count.
pub const DATA_PLANE_CORES_FILE: &str = "data_plane_cores";

/// Check `configured` against the persisted core count under `data_dir`, or
/// record it when `data_dir` has not yet recorded one.
///
/// Refuses `configured == 0`, corrupt or unreadable markers, non-contiguous
/// legacy `sparse/core-<id>.redb` layouts, and mismatches between persisted
/// and configured counts with [`crate::Error::Config`], without overwriting an
/// existing marker.
pub fn check_or_record_data_plane_cores(data_dir: &Path, configured: usize) -> crate::Result<()> {
    ensure_nonzero_cores(configured)?;

    let marker_path = data_dir.join(DATA_PLANE_CORES_FILE);
    match std::fs::symlink_metadata(&marker_path) {
        Ok(_) => {
            let raw =
                std::fs::read_to_string(&marker_path).map_err(|err| crate::Error::Config {
                    detail: format!(
                        "cannot read {} (configured data_plane_cores is {configured} via \
                     server.data_plane_cores / NODEDB_DATA_PLANE_CORES): {err}",
                        marker_path.display(),
                    ),
                })?;
            let persisted = parse_marker(&raw, &marker_path, configured)?;
            if persisted != configured {
                return Err(crate::Error::Config {
                    detail: format!(
                        "data_plane_cores mismatch at {}: persisted core count is {persisted}, \
                         but configured core count is {configured}; change \
                         server.data_plane_cores (or NODEDB_DATA_PLANE_CORES) back to {persisted} \
                         or use a fresh data_dir",
                        marker_path.display(),
                    ),
                });
            }
            Ok(())
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            check_legacy_or_record(data_dir, &marker_path, configured)
        }
        Err(err) => Err(crate::Error::Config {
            detail: format!(
                "cannot inspect {} (configured data_plane_cores is {configured} via \
                 server.data_plane_cores / NODEDB_DATA_PLANE_CORES): {err}",
                marker_path.display(),
            ),
        }),
    }
}

/// Atomically persist `num_cores` to `<data_dir>/data_plane_cores`.
pub fn write_data_plane_cores_marker(data_dir: &Path, num_cores: usize) -> crate::Result<()> {
    ensure_nonzero_cores(num_cores)?;
    std::fs::create_dir_all(data_dir)?;
    let contents = format!("{num_cores}\n");
    nodedb_wal::segment::atomic_write_fsync(data_dir, DATA_PLANE_CORES_FILE, contents.as_bytes())?;
    Ok(())
}

fn ensure_nonzero_cores(cores: usize) -> crate::Result<()> {
    if cores == 0 {
        return Err(crate::Error::Config {
            detail: "invalid data_plane_cores count 0; set server.data_plane_cores \
                     (or NODEDB_DATA_PLANE_CORES) to at least 1"
                .into(),
        });
    }
    Ok(())
}

/// Parse `<data_dir>/data_plane_cores` strictly as a positive base-10 integer
/// with at most one trailing newline (`\n` or `\r\n`).
fn parse_marker(raw: &str, marker_path: &Path, configured: usize) -> crate::Result<usize> {
    let stripped = raw.strip_suffix('\n').unwrap_or(raw);
    let stripped = stripped.strip_suffix('\r').unwrap_or(stripped);
    if stripped.is_empty() || !stripped.bytes().all(|b| b.is_ascii_digit()) {
        return Err(crate::Error::Config {
            detail: format!(
                "invalid persisted core count in {} (configured data_plane_cores is \
                 {configured} via server.data_plane_cores / NODEDB_DATA_PLANE_CORES): \
                 expected a positive integer",
                marker_path.display(),
            ),
        });
    }
    let persisted = stripped
        .parse::<usize>()
        .map_err(|_| crate::Error::Config {
            detail: format!(
                "invalid persisted core count in {} (configured data_plane_cores is \
             {configured} via server.data_plane_cores / NODEDB_DATA_PLANE_CORES): \
             integer out of range",
                marker_path.display(),
            ),
        })?;
    if persisted == 0 {
        return Err(crate::Error::Config {
            detail: format!(
                "invalid persisted core count 0 in {} (configured data_plane_cores is \
                 {configured} via server.data_plane_cores / NODEDB_DATA_PLANE_CORES): \
                 persisted count must be at least 1",
                marker_path.display(),
            ),
        });
    }
    Ok(persisted)
}

/// When `data_plane_cores` is absent, scan `<data_dir>/sparse/` for legacy
/// `core-<id>.redb` files before deciding whether `data_dir` is fresh.
fn check_legacy_or_record(
    data_dir: &Path,
    marker_path: &Path,
    configured: usize,
) -> crate::Result<()> {
    let sparse_dir = data_dir.join("sparse");
    let entries = match std::fs::read_dir(&sparse_dir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return write_data_plane_cores_marker(data_dir, configured);
        }
        Err(err) => {
            return Err(crate::Error::Config {
                detail: format!(
                    "cannot scan {} for existing core stores (marker {} absent, configured \
                     data_plane_cores is {configured} via server.data_plane_cores / \
                     NODEDB_DATA_PLANE_CORES): {err}",
                    sparse_dir.display(),
                    marker_path.display(),
                ),
            });
        }
    };

    let mut ids = BTreeSet::new();
    for entry in entries {
        let entry = entry.map_err(|err| crate::Error::Config {
            detail: format!(
                "cannot read entry in {} (configured data_plane_cores is {configured} via \
                 server.data_plane_cores / NODEDB_DATA_PLANE_CORES): {err}",
                sparse_dir.display(),
            ),
        })?;
        let file_type = entry.file_type().map_err(|err| crate::Error::Config {
            detail: format!(
                "cannot inspect entry in {} (configured data_plane_cores is {configured} via \
                 server.data_plane_cores / NODEDB_DATA_PLANE_CORES): {err}",
                sparse_dir.display(),
            ),
        })?;
        if file_type.is_dir() {
            continue;
        }
        if let Some(id) = entry
            .file_name()
            .to_str()
            .and_then(parse_sparse_core_filename)
        {
            ids.insert(id);
        }
    }

    if ids.is_empty() {
        return write_data_plane_cores_marker(data_dir, configured);
    }

    let detected = ids.len();
    if !ids.iter().copied().eq(0..detected) {
        let found: Vec<usize> = ids.into_iter().collect();
        return Err(crate::Error::Config {
            detail: format!(
                "non-contiguous core stores in {} ({found:?}) with missing marker {}; \
                 configured data_plane_cores is {configured} via server.data_plane_cores / \
                 NODEDB_DATA_PLANE_CORES",
                sparse_dir.display(),
                marker_path.display(),
            ),
        });
    }

    if detected != configured {
        return Err(crate::Error::Config {
            detail: format!(
                "data_plane_cores mismatch for {} (marker {} absent, detected {detected} \
                 existing core stores 0..{detected}): configured core count is {configured}; \
                 change server.data_plane_cores (or NODEDB_DATA_PLANE_CORES) to {detected}",
                sparse_dir.display(),
                marker_path.display(),
            ),
        });
    }

    write_data_plane_cores_marker(data_dir, configured)
}

fn parse_sparse_core_filename(name: &str) -> Option<usize> {
    let id_str = name.strip_prefix("core-")?.strip_suffix(".redb")?;
    if id_str.is_empty()
        || !id_str.bytes().all(|b| b.is_ascii_digit())
        || (id_str.len() > 1 && id_str.starts_with('0'))
    {
        return None;
    }
    id_str.parse::<usize>().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn expect_config_err(res: crate::Result<()>) -> String {
        match res {
            Err(crate::Error::Config { detail }) => detail,
            other => panic!("expected Error::Config, got {other:?}"),
        }
    }

    #[test]
    fn fresh_data_dir_with_diagnostics_records_and_accepts_reboot() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("node");
        std::fs::create_dir_all(data_dir.join("diagnostics")).unwrap();

        check_or_record_data_plane_cores(&data_dir, 4).unwrap();
        let marker = data_dir.join(DATA_PLANE_CORES_FILE);
        assert_eq!(std::fs::read_to_string(&marker).unwrap(), "4\n");

        check_or_record_data_plane_cores(&data_dir, 4).unwrap();
        assert_eq!(std::fs::read_to_string(&marker).unwrap(), "4\n");
    }

    #[test]
    fn mismatched_reboot_refuses_without_modifying_marker() {
        for (persisted, configured) in [(4, 2), (2, 4)] {
            let dir = tempfile::tempdir().unwrap();
            let marker = dir.path().join(DATA_PLANE_CORES_FILE);
            check_or_record_data_plane_cores(dir.path(), persisted).unwrap();

            let msg = expect_config_err(check_or_record_data_plane_cores(dir.path(), configured));
            assert!(
                msg.contains(&marker.display().to_string()),
                "missing path in: {msg}"
            );
            assert!(
                msg.contains(&persisted.to_string()),
                "missing persisted count in: {msg}"
            );
            assert!(
                msg.contains(&configured.to_string()),
                "missing configured count in: {msg}"
            );
            assert!(
                msg.contains("server.data_plane_cores") && msg.contains("NODEDB_DATA_PLANE_CORES"),
                "missing config keys in: {msg}"
            );
            assert_eq!(
                std::fs::read_to_string(&marker).unwrap(),
                format!("{persisted}\n"),
                "marker must not be overwritten"
            );
        }
    }

    #[test]
    fn corrupt_empty_zero_and_garbage_markers_refuse_without_overwrite() {
        let dir = tempfile::tempdir().unwrap();
        let marker = dir.path().join(DATA_PLANE_CORES_FILE);

        for bad in [
            b"".as_slice(),
            b"\n",
            b"0\n",
            b"00\n",
            b"abc\n",
            b"4abc\n",
            b"+4\n",
            b"-4\n",
            b" 4\n",
            b"4 \n",
            b"4\n\n",
            &[0xFF, 0xFE, b'\n'],
        ] {
            std::fs::write(&marker, bad).unwrap();
            let msg = expect_config_err(check_or_record_data_plane_cores(dir.path(), 4));
            assert!(
                msg.contains(&marker.display().to_string()),
                "missing path in: {msg}"
            );
            assert!(msg.contains('4'), "missing configured count in: {msg}");
            assert!(
                msg.contains("server.data_plane_cores") && msg.contains("NODEDB_DATA_PLANE_CORES"),
                "missing config keys in: {msg}"
            );
            assert_eq!(
                std::fs::read(&marker).unwrap(),
                bad,
                "corrupt marker must not be overwritten"
            );
        }
    }

    #[test]
    fn legacy_sparse_cores_backfill_on_match_and_refuse_on_mismatch() {
        let dir = tempfile::tempdir().unwrap();
        let sparse = dir.path().join("sparse");
        std::fs::create_dir_all(&sparse).unwrap();
        for id in 0..4 {
            std::fs::write(sparse.join(format!("core-{id}.redb")), b"").unwrap();
        }

        let marker = dir.path().join(DATA_PLANE_CORES_FILE);
        let msg = expect_config_err(check_or_record_data_plane_cores(dir.path(), 2));
        assert!(msg.contains('4'), "missing detected count in: {msg}");
        assert!(msg.contains('2'), "missing configured count in: {msg}");
        assert!(!marker.exists(), "mismatch must not write marker");

        check_or_record_data_plane_cores(dir.path(), 4).unwrap();
        assert_eq!(std::fs::read_to_string(&marker).unwrap(), "4\n");
    }

    #[test]
    fn non_contiguous_legacy_sparse_cores_refuse() {
        let dir = tempfile::tempdir().unwrap();
        let sparse = dir.path().join("sparse");
        std::fs::create_dir_all(&sparse).unwrap();
        std::fs::write(sparse.join("core-0.redb"), b"").unwrap();
        std::fs::write(sparse.join("core-2.redb"), b"").unwrap();

        let msg = expect_config_err(check_or_record_data_plane_cores(dir.path(), 2));
        assert!(
            msg.contains("non-contiguous"),
            "expected non-contiguous error, got: {msg}"
        );
        assert!(!dir.path().join(DATA_PLANE_CORES_FILE).exists());
    }

    #[test]
    fn zero_configured_cores_refuses() {
        let dir = tempfile::tempdir().unwrap();
        expect_config_err(check_or_record_data_plane_cores(dir.path(), 0));
        expect_config_err(write_data_plane_cores_marker(dir.path(), 0));
        assert!(!dir.path().join(DATA_PLANE_CORES_FILE).exists());
    }
}
