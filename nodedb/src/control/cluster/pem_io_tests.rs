use super::*;

#[test]
fn pem_wrap_is_canonical() {
    let der = b"hello";
    let pem = pem_encode("CERTIFICATE", der);
    assert!(pem.starts_with("-----BEGIN CERTIFICATE-----\n"));
    assert!(pem.ends_with("-----END CERTIFICATE-----\n"));
    // "hello" in base64 is "aGVsbG8=" — under 64 chars, so one line.
    assert!(pem.contains("aGVsbG8=\n"));
}

#[test]
fn write_pem_cert_roundtrips() {
    let td = tempfile::tempdir().unwrap();
    let path = td.path().join("t.crt");
    write_pem_cert(td.path(), "t.crt", b"deadbeef").unwrap();
    let back = fs::read_to_string(&path).unwrap();
    assert!(back.starts_with("-----BEGIN CERTIFICATE-----\n"));
}

#[test]
fn write_pem_private_key_sets_0600_on_unix() {
    let td = tempfile::tempdir().unwrap();
    let path = td.path().join("t.key");
    write_pem_private_key(td.path(), "t.key", b"secret").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }
}

#[cfg(unix)]
#[test]
fn replace_file_keeps_a_symlink_and_replaces_its_target() {
    let td = tempfile::tempdir().unwrap();
    let target = td.path().join("secret.v1");
    let link = td.path().join("secret");
    fs::write(&target, b"old").unwrap();
    std::os::unix::fs::symlink(&target, &link).unwrap();

    replace_file(&link, b"new").unwrap();

    assert!(fs::symlink_metadata(&link).unwrap().is_symlink());
    assert_eq!(fs::read(&target).unwrap(), b"new");

    let fresh = td.path().join("fresh");
    replace_file(&fresh, b"first").unwrap();
    assert_eq!(fs::read(&fresh).unwrap(), b"first");
}

#[cfg(unix)]
#[test]
fn replace_file_leaves_an_owner_only_file_and_no_temporary() {
    use std::os::unix::fs::PermissionsExt;
    let td = tempfile::tempdir().unwrap();
    let path = td.path().join("secret");
    fs::write(&path, b"old").unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();

    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| replace_file(&path, b"new").unwrap());
        }
    });

    assert_eq!(fs::read(&path).unwrap(), b"new");
    let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600);
    assert_eq!(fs::read_dir(td.path()).unwrap().count(), 1);
}

#[cfg(unix)]
#[test]
fn replace_file_creates_the_target_of_a_dangling_symlink() {
    let td = tempfile::tempdir().unwrap();
    let link = td.path().join("secret");
    std::os::unix::fs::symlink("secret.v1", &link).unwrap();

    replace_file(&link, b"first").unwrap();

    assert!(fs::symlink_metadata(&link).unwrap().is_symlink());
    assert_eq!(fs::read(td.path().join("secret.v1")).unwrap(), b"first");
}
