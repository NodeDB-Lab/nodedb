// SPDX-License-Identifier: BUSL-1.1

//! Start a Raft group's log at a chosen point, with no prior log.
//!
//! A cluster restore rebuilds every group's state machine from backups and
//! then starts each group's log at the restored point: the snapshot marker
//! at `(snapshot_index, snapshot_term)`, the durable applied index there,
//! and the entries after it that every replica writes alike. The next boot
//! loads the file as it loads any group log.

use std::ffi::OsString;
use std::path::{Path, PathBuf};

use nodedb_raft::message::LogEntry;
use nodedb_raft::state::HardState;
use uuid::Uuid;

use crate::error::ClusterError;
use crate::raft_storage::RedbLogStorage;
use crate::raft_storage_ops::LogOp;

/// Where group `group_id` keeps its log under `data_dir`.
pub fn group_log_path(data_dir: &Path, group_id: u64) -> PathBuf {
    data_dir.join(format!("raft/group-{group_id}.redb"))
}

/// The log a group starts from.
#[derive(Debug, Clone, Copy)]
pub struct GroupLogStart<'a> {
    /// Index the state machine holds every entry through.
    pub snapshot_index: u64,
    /// Term recorded for `snapshot_index`.
    pub snapshot_term: u64,
    /// The term the group's hard state starts in, with no vote cast.
    pub current_term: u64,
    /// Entries after `snapshot_index`, consecutive from `snapshot_index + 1`,
    /// not yet applied.
    pub entries: &'a [LogEntry],
}

fn refuse(path: &Path, why: String) -> ClusterError {
    ClusterError::Storage {
        detail: format!("start raft log {}: {why}", path.display()),
    }
}

fn parent_dir(path: &Path) -> &Path {
    match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    }
}

fn staging_log_path(path: &Path) -> crate::Result<PathBuf> {
    let file_name = path
        .file_name()
        .ok_or_else(|| refuse(path, "target has no file name".into()))?;
    let mut tmp_name = OsString::from(".");
    tmp_name.push(file_name);
    tmp_name.push(format!(".{}.tmp", Uuid::new_v4()));
    Ok(parent_dir(path).join(tmp_name))
}

fn sync_parent(path: &Path) -> crate::Result<()> {
    std::fs::File::open(parent_dir(path))
        .and_then(|dir| dir.sync_all())
        .map_err(|e| refuse(path, format!("fsync parent directory: {e}")))
}

struct StagingCleanup(Option<PathBuf>);

impl Drop for StagingCleanup {
    fn drop(&mut self) {
        if let Some(path) = self.0.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

/// Publish `staging` at `target` through `link`, which must fail when `target`
/// exists. A file system without hard links cannot link, so the target name is
/// reserved with an exclusive create and the rename replaces only that
/// reservation. A writer that created the target first, or after the
/// reservation, finds it present and refuses.
fn publish_staged(
    staging: &Path,
    target: &Path,
    link: impl FnOnce(&Path, &Path) -> std::io::Result<()>,
) -> crate::Result<()> {
    match link(staging, target) {
        Ok(()) => return Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            return Err(refuse(target, "a log already exists there".into()));
        }
        Err(_) => {}
    }
    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(target)
    {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            return Err(refuse(target, "a log already exists there".into()));
        }
        Err(e) => return Err(refuse(target, format!("publish staged log: {e}"))),
    }
    std::fs::rename(staging, target).map_err(|e| {
        let _ = std::fs::remove_file(target);
        refuse(target, format!("publish staged log: {e}"))
    })
}

fn install_staged_log(
    staging: &Path,
    target: &Path,
    start: &GroupLogStart<'_>,
) -> crate::Result<()> {
    let cleanup = StagingCleanup(Some(staging.to_path_buf()));
    let hard_state = HardState {
        current_term: start.current_term,
        voted_for: 0,
        ordinal_floor: 0,
    };
    let mut ops = Vec::with_capacity(4);
    ops.push(LogOp::Compact {
        index: start.snapshot_index,
        term: start.snapshot_term,
    });
    if !start.entries.is_empty() {
        ops.push(LogOp::Append(start.entries));
    }
    ops.push(LogOp::HardState(&hard_state));
    ops.push(LogOp::AppliedIndex(start.snapshot_index));

    // Close the redb handle before rename so its file lock is released.
    {
        let mut storage = RedbLogStorage::open(staging)?;
        storage.commit_ops(&ops)?;
    }
    // `hard_link` fails when the target exists, where `rename` replaces it, so
    // a log another writer created after the caller's check is never
    // overwritten. Dropping the guard removes the staging link.
    publish_staged(staging, target, |from, to| std::fs::hard_link(from, to))?;
    drop(cleanup);
    sync_parent(target)
}

/// Write group log `path` so it starts at `start`. Refuses a path that
/// exists: the start never merges into an earlier log.
pub fn start_group_log(path: &Path, start: &GroupLogStart<'_>) -> crate::Result<()> {
    if path.exists() {
        return Err(refuse(path, "a log already exists there".into()));
    }
    let mut expected = start.snapshot_index;
    let mut last_term = start.snapshot_term;
    for entry in start.entries {
        expected += 1;
        if entry.index != expected {
            return Err(refuse(
                path,
                format!("entry {} follows {}", entry.index, expected - 1),
            ));
        }
        if entry.term < last_term {
            return Err(refuse(
                path,
                format!(
                    "entry {} has term {} below {last_term}",
                    entry.index, entry.term
                ),
            ));
        }
        last_term = entry.term;
    }
    if start.current_term < last_term {
        return Err(refuse(
            path,
            format!(
                "current term {} is below the log's last term {last_term}",
                start.current_term
            ),
        ));
    }

    let staging = staging_log_path(path)?;
    install_staged_log(&staging, path, start)
}

#[cfg(test)]
mod tests {
    use nodedb_raft::storage::LogStorage;

    use super::*;
    use crate::multi_raft::MultiRaft;
    use crate::routing::RoutingTable;

    fn entry(index: u64, term: u64) -> LogEntry {
        LogEntry {
            term,
            index,
            data: index.to_le_bytes().to_vec(),
        }
    }

    #[test]
    fn a_started_log_reloads_at_its_start() {
        let dir = tempfile::tempdir().unwrap();
        let path = group_log_path(dir.path(), 0);
        let entries = [entry(11, 7), entry(12, 7)];
        start_group_log(
            &path,
            &GroupLogStart {
                snapshot_index: 10,
                snapshot_term: 7,
                current_term: 9,
                entries: &entries,
            },
        )
        .unwrap();

        let storage = RedbLogStorage::open(&path).unwrap();
        assert_eq!(storage.snapshot_metadata(), (10, 7));
        assert_eq!(storage.load_entries_after(10).unwrap(), entries);
        assert_eq!(storage.load_hard_state().unwrap().current_term, 9);
        assert_eq!(storage.load_hard_state().unwrap().voted_for, 0);
        assert_eq!(storage.load_applied_index().unwrap(), 10);
        drop(storage);

        let rt = RoutingTable::uniform(1, &[1], 1);
        let mut mr = MultiRaft::new(1, rt, dir.path().to_path_buf());
        mr.add_group(0, vec![]).unwrap();
        assert_eq!(mr.first_available_index(0), Some(11));
        assert_eq!(mr.log_term_at(0, 10), Some(7));
        assert_eq!(mr.log_term_at(0, 12), Some(7));
        assert_eq!(mr.log_term_at(0, 13), None);
    }

    fn start(entries: &[LogEntry], current_term: u64) -> GroupLogStart<'_> {
        GroupLogStart {
            snapshot_index: 5,
            snapshot_term: 3,
            current_term,
            entries,
        }
    }

    #[test]
    fn a_bad_start_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let gap = [entry(7, 3)];
        let falling = [entry(6, 2)];
        let behind = [entry(6, 4)];
        for (name, entries, term) in [
            ("gap", &gap[..], 3),
            ("falling", &falling[..], 3),
            ("behind", &behind[..], 3),
        ] {
            let path = dir.path().join(name);
            assert!(
                start_group_log(&path, &start(entries, term)).is_err(),
                "{name}"
            );
            assert!(!path.exists(), "{name}: nothing was written");
        }

        let path = group_log_path(dir.path(), 4);
        start_group_log(&path, &start(&[], 3)).unwrap();
        assert!(
            start_group_log(&path, &start(&[], 3)).is_err(),
            "an existing log is never overwritten"
        );
    }

    #[test]
    fn a_started_log_leaves_no_staging_files() {
        let dir = tempfile::tempdir().unwrap();
        let path = group_log_path(dir.path(), 0);
        let entries = [entry(6, 3)];
        start_group_log(&path, &start(&entries, 3)).unwrap();

        let raft_dir = path.parent().unwrap();
        let names: Vec<String> = std::fs::read_dir(raft_dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names, vec!["group-0.redb"]);
    }

    #[test]
    fn a_log_created_after_the_existence_check_is_not_overwritten() {
        let dir = tempfile::tempdir().unwrap();
        let raft_dir = dir.path().join("raft");
        std::fs::create_dir_all(&raft_dir).unwrap();

        // Another writer creates the target between `start_group_log`'s check
        // and the publish. `rename` replaced it; the publish refuses instead.
        let target = raft_dir.join("group-2.redb");
        std::fs::write(&target, b"another writer's log").unwrap();
        let staging = staging_log_path(&target).unwrap();
        let err = install_staged_log(&staging, &target, &start(&[], 3)).unwrap_err();
        assert!(err.to_string().contains("already exists"), "{err}");
        assert_eq!(std::fs::read(&target).unwrap(), b"another writer's log");
        assert!(!staging.exists(), "staging file must be removed on refusal");
    }

    #[test]
    fn failed_install_cleans_staging_and_allows_retry() {
        let dir = tempfile::tempdir().unwrap();
        let raft_dir = dir.path().join("raft");
        std::fs::create_dir_all(&raft_dir).unwrap();

        // Make the target a non-empty directory so rename fails after staging
        // and committing the redb log.
        let blocked_target = raft_dir.join("blocked");
        std::fs::create_dir_all(blocked_target.join("keep")).unwrap();
        let staging = staging_log_path(&raft_dir.join("group-1.redb")).unwrap();
        assert!(install_staged_log(&staging, &blocked_target, &start(&[], 3)).is_err());
        assert!(!staging.exists(), "staging file must be removed on failure");

        let names: Vec<String> = std::fs::read_dir(&raft_dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names, vec!["blocked"]);

        let retry_target = group_log_path(dir.path(), 1);
        start_group_log(&retry_target, &start(&[], 4)).unwrap();
        assert!(retry_target.exists());
    }

    #[test]
    fn a_file_system_without_hard_links_publishes_by_rename() {
        let dir = tempfile::tempdir().unwrap();
        let staging = dir.path().join("staging");
        let target = dir.path().join("target");
        std::fs::write(&staging, b"staged").unwrap();

        publish_staged(&staging, &target, |_, _| {
            Err(std::io::Error::from(std::io::ErrorKind::Unsupported))
        })
        .unwrap();

        assert_eq!(std::fs::read(&target).unwrap(), b"staged");
        assert!(!staging.exists(), "the rename moves the staged file");
    }

    #[test]
    fn a_rename_publish_never_overwrites_an_existing_target() {
        let dir = tempfile::tempdir().unwrap();
        let staging = dir.path().join("staging");
        let target = dir.path().join("target");
        std::fs::write(&staging, b"staged").unwrap();
        std::fs::write(&target, b"other writer").unwrap();

        let err = publish_staged(&staging, &target, |_, _| {
            Err(std::io::Error::from(std::io::ErrorKind::Unsupported))
        })
        .unwrap_err();

        assert!(err.to_string().contains("already exists"), "{err}");
        assert_eq!(std::fs::read(&target).unwrap(), b"other writer");
        assert!(staging.exists());
    }
}
