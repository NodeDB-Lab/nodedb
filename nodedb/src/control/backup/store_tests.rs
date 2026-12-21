use super::*;

fn settings(root: &Path) -> BackupStorageSettings {
    BackupStorageSettings {
        local_root: Some(root.to_path_buf()),
        ..Default::default()
    }
}

#[test]
fn a_file_uri_inside_the_root_resolves() {
    let dir = tempfile::tempdir().expect("tempdir");
    let uri = format!("file://{}/nightly/db.ndbb", dir.path().display());
    let object = BackupObject::resolve(&uri, Some(&settings(dir.path()))).expect("resolve");
    assert_eq!(object.path.as_ref(), "nightly/db.ndbb");
}

#[test]
fn a_file_uri_outside_the_root_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let s = settings(dir.path());
    for uri in [
        "file:///etc/passwd".to_string(),
        format!("file://{}/../escape", dir.path().display()),
        format!("file://{}", dir.path().display()),
    ] {
        assert!(BackupObject::resolve(&uri, Some(&s)).is_err(), "{uri}");
    }
}

#[cfg(unix)]
#[test]
fn a_symlink_out_of_the_root_is_refused() {
    let outside = tempfile::tempdir().expect("outside dir");
    let dir = tempfile::tempdir().expect("tempdir");
    std::os::unix::fs::symlink(outside.path(), dir.path().join("escape"))
        .expect("symlink a directory out");
    std::fs::write(outside.path().join("file.ndbb"), b"x").expect("outside file");
    std::os::unix::fs::symlink(
        outside.path().join("file.ndbb"),
        dir.path().join("link.ndbb"),
    )
    .expect("symlink a file out");
    let s = settings(dir.path());
    for name in ["escape/new.ndbb", "escape/deeper/new.ndbb", "link.ndbb"] {
        let uri = format!("file://{}/{name}", dir.path().display());
        assert!(
            matches!(
                BackupObject::resolve(&uri, Some(&s)),
                Err(BackupUriError::OutsideLocalRoot { .. })
            ),
            "{uri} leaves the root through a symlink"
        );
    }
}

#[cfg(unix)]
#[test]
fn a_symlink_that_stays_in_the_root_resolves_to_its_target() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::create_dir(dir.path().join("real")).expect("real dir");
    std::os::unix::fs::symlink(dir.path().join("real"), dir.path().join("alias"))
        .expect("symlink inside the root");
    let uri = format!("file://{}/alias/db.ndbb", dir.path().display());
    let object = BackupObject::resolve(&uri, Some(&settings(dir.path()))).expect("resolve");
    assert_eq!(object.path.as_ref(), "real/db.ndbb");
}

#[test]
fn a_file_uri_without_a_root_is_refused() {
    assert!(matches!(
        BackupObject::resolve("file:///tmp/x", None),
        Err(BackupUriError::NoLocalRoot { .. })
    ));
}

#[test]
fn an_unknown_scheme_and_a_bare_bucket_are_refused() {
    assert!(matches!(
        BackupObject::resolve("ftp://host/x", None),
        Err(BackupUriError::UnsupportedScheme { .. })
    ));
    assert!(matches!(
        BackupObject::resolve("s3://bucket", None),
        Err(BackupUriError::Malformed { .. })
    ));
}

/// A component swapped for an out-of-root symlink between the resolve and
/// the write refuses the write, and nothing lands outside the root.
#[cfg(unix)]
#[tokio::test]
async fn a_symlink_swapped_in_after_resolve_refuses_the_write_and_the_read() {
    let outside = tempfile::tempdir().expect("outside dir");
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::create_dir(dir.path().join("nightly")).expect("in-root dir");
    let uri = format!("file://{}/nightly/db.ndbb", dir.path().display());
    let object = BackupObject::resolve(&uri, Some(&settings(dir.path()))).expect("resolve");

    std::fs::remove_dir(dir.path().join("nightly")).expect("remove the dir");
    std::os::unix::fs::symlink(outside.path(), dir.path().join("nightly"))
        .expect("swap in a symlink out of the root");

    assert!(
        matches!(
            object.put(vec![1, 2, 3]).await,
            Err(BackupIoError::Refused(
                BackupUriError::OutsideLocalRoot { .. }
            ))
        ),
        "the write follows the swapped-in symlink"
    );
    assert!(
        !outside.path().join("db.ndbb").exists(),
        "the write landed outside the root"
    );
    std::fs::write(outside.path().join("db.ndbb"), b"outside").expect("outside file");
    assert!(
        matches!(
            object.get().await,
            Err(BackupIoError::Refused(
                BackupUriError::OutsideLocalRoot { .. }
            ))
        ),
        "the read follows the swapped-in symlink"
    );
}

/// The final component swapped for a symlink refuses the read.
#[cfg(unix)]
#[tokio::test]
async fn a_file_swapped_for_a_symlink_after_resolve_refuses_the_read() {
    let outside = tempfile::tempdir().expect("outside dir");
    std::fs::write(outside.path().join("secret"), b"outside").expect("outside file");
    let dir = tempfile::tempdir().expect("tempdir");
    let uri = format!("file://{}/db.ndbb", dir.path().display());
    let object = BackupObject::resolve(&uri, Some(&settings(dir.path()))).expect("resolve");
    std::os::unix::fs::symlink(outside.path().join("secret"), dir.path().join("db.ndbb"))
        .expect("place a symlink at the object");
    assert!(matches!(
        object.get().await,
        Err(BackupIoError::Refused(
            BackupUriError::OutsideLocalRoot { .. }
        ))
    ));
}

#[tokio::test]
async fn an_object_round_trips_through_the_local_root() {
    let dir = tempfile::tempdir().expect("tempdir");
    let uri = format!("file://{}/a/b.ndbb", dir.path().display());
    let object = BackupObject::resolve(&uri, Some(&settings(dir.path()))).expect("resolve");
    object.put(vec![1, 2, 3]).await.expect("put");
    assert_eq!(object.get().await.expect("get"), vec![1, 2, 3]);
}

#[tokio::test]
async fn scoped_local_uri_isolates_per_database_namespace() {
    let dir = tempfile::tempdir().expect("tempdir");
    let s = settings(dir.path());
    let uri = format!("file://{}/nightly/app.ndbb", dir.path().display());
    let db2 = BackupObject::resolve_for_database(&uri, Some(&s), DatabaseId::new(2))
        .expect("resolve db2");
    assert_eq!(db2.path.as_ref(), "db_2/nightly/app.ndbb");
    assert!(db2.uri().ends_with("/db_2/nightly/app.ndbb"));
    db2.put(b"db2-bytes".to_vec()).await.expect("put db2");
    assert_eq!(db2.get().await.expect("get db2"), b"db2-bytes");
    assert!(dir.path().join("db_2/nightly/app.ndbb").is_file());
    assert!(!dir.path().join("nightly/app.ndbb").exists());

    // Another database resolving the same logical URI cannot see db2's object.
    let db3 = BackupObject::resolve_for_database(&uri, Some(&s), DatabaseId::new(3))
        .expect("resolve db3");
    assert_eq!(db3.path.as_ref(), "db_3/nightly/app.ndbb");
    assert!(db3.get().await.is_err());

    // Explicitly naming `db_2/...` while scoped to db3 stays inside `db_3/db_2/...`.
    let cross_uri = format!("file://{}/db_2/nightly/app.ndbb", dir.path().display());
    let db3_nested = BackupObject::resolve_for_database(&cross_uri, Some(&s), DatabaseId::new(3))
        .expect("resolve nested");
    assert_eq!(db3_nested.path.as_ref(), "db_3/db_2/nightly/app.ndbb");
    assert!(db3_nested.get().await.is_err());
}

#[test]
fn scoped_s3_uri_prefixes_database_namespace() {
    let object = BackupObject::resolve_for_database(
        "s3://backups-prod/nightly/app.ndbb",
        None,
        DatabaseId::new(42),
    )
    .expect("resolve s3 scoped");
    assert_eq!(object.path.as_ref(), "db_42/nightly/app.ndbb");
    assert_eq!(object.uri(), "s3://backups-prod/db_42/nightly/app.ndbb");
}

#[test]
fn scoped_uri_rejects_traversal_backslashes_and_nested_schemes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let s = settings(dir.path());
    let root = dir.path().display();
    for bad in [
        format!("file://{root}/../escape.ndbb"),
        format!("file://{root}/./escape.ndbb"),
        format!("file://{root}/a\\b.ndbb"),
        format!("file://{root}/a\0b.ndbb"),
        format!("file://{root}/file:///etc/passwd"),
        format!("file://{root}/s3://other/key"),
        "s3://bucket//leading.ndbb".to_string(),
        "s3://bucket/a/../secret.ndbb".to_string(),
        "s3://bucket/a/./secret.ndbb".to_string(),
        "s3://bucket/a\\b.ndbb".to_string(),
        "s3://bucket/a\0b.ndbb".to_string(),
        "s3://bucket/s3://other/secret.ndbb".to_string(),
        "s3://bucket/trailing/".to_string(),
    ] {
        assert!(
            BackupObject::resolve_for_database(&bad, Some(&s), DatabaseId::new(7)).is_err(),
            "expected rejection for {bad}"
        );
    }
}

#[cfg(unix)]
#[test]
fn scoped_local_uri_refuses_symlink_at_database_namespace() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::create_dir(dir.path().join("db_1")).expect("db_1 dir");
    std::os::unix::fs::symlink(dir.path().join("db_1"), dir.path().join("db_2"))
        .expect("symlink db_2 -> db_1");
    let uri = format!("file://{}/app.ndbb", dir.path().display());
    assert!(matches!(
        BackupObject::resolve_for_database(&uri, Some(&settings(dir.path())), DatabaseId::new(2)),
        Err(BackupUriError::OutsideLocalRoot { .. })
    ));
}
