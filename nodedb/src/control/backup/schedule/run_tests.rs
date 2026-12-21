use super::*;
use crate::control::backup::schedule::envelopes::list_envelopes;

fn schedule(root: &std::path::Path, keep: u64) -> BackupScheduleSettings {
    BackupScheduleSettings {
        database: "sales".into(),
        target: format!("file://{}/nightly/", root.display()),
        cron: "0 3 * * *".into(),
        keep,
    }
}

fn storage(root: &std::path::Path) -> BackupStorageSettings {
    BackupStorageSettings {
        local_root: Some(root.to_path_buf()),
        ..Default::default()
    }
}

#[tokio::test]
async fn each_run_writes_an_envelope_and_keep_removes_the_oldest() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let (schedule, storage) = (schedule(&root, 2), storage(&root));

    let mut deleted = Vec::new();
    for (at, body) in [(1_000, b"one"), (2_000, b"two"), (3_000, b"thr")] {
        let run = write_and_retain(&schedule, Some(&storage), at, body.to_vec())
            .await
            .unwrap();
        assert!(run.envelope_uri.ends_with(&envelope_name("sales", at)));
        assert_eq!(run.bytes, 3);
        deleted.push(run.deleted);
    }
    assert_eq!(deleted, [0, 0, 1]);

    let nightly = root.join("nightly");
    assert!(!nightly.join(envelope_name("sales", 1_000)).exists());
    assert_eq!(
        std::fs::read(nightly.join(envelope_name("sales", 3_000))).unwrap(),
        b"thr"
    );
    let target = BackupObject::resolve(schedule.target_prefix(), Some(&storage)).unwrap();
    let left: Vec<u64> = list_envelopes(target.store(), target.path(), "sales")
        .await
        .unwrap()
        .into_iter()
        .map(|envelope| envelope.at_unix_ms)
        .collect();
    assert_eq!(left, [2_000, 3_000]);
}

#[tokio::test]
async fn a_repeated_minute_rewrites_its_own_envelope() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let (schedule, storage) = (schedule(&root, 5), storage(&root));
    for body in [b"first", b"again"] {
        let run = write_and_retain(&schedule, Some(&storage), 60_000, body.to_vec())
            .await
            .unwrap();
        assert_eq!(run.deleted, 0);
    }
    let nightly = root.join("nightly");
    assert_eq!(std::fs::read_dir(&nightly).unwrap().count(), 1);
    assert_eq!(
        std::fs::read(nightly.join(envelope_name("sales", 60_000))).unwrap(),
        b"again"
    );
}

#[tokio::test]
async fn a_target_outside_the_local_root_writes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let elsewhere = tempfile::tempdir().unwrap();
    let schedule = schedule(&elsewhere.path().canonicalize().unwrap(), 1);
    assert!(
        write_and_retain(&schedule, Some(&storage(&root)), 1, vec![1])
            .await
            .is_err()
    );
    assert!(std::fs::read_dir(&root).unwrap().next().is_none());
}
