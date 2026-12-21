use super::*;
use std::io::Write as _;
use std::os::unix::fs::PermissionsExt as _;

/// Create a regular file in `dir` with the given Unix mode and 32 bytes of content.
fn make_file_with_mode(dir: &std::path::Path, name: &str, mode: u32) -> std::path::PathBuf {
    let path = dir.join(name);
    let mut f = std::fs::File::create(&path).unwrap();
    f.write_all(&[0x42u8; 32]).unwrap();
    drop(f);
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
    path
}

#[test]
#[cfg(unix)]
fn mode_0o644_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let path = make_file_with_mode(dir.path(), "key.bin", 0o644);
    let err = check_key_file(&path).unwrap_err();
    let detail = format!("{err:?}");
    // Error message must contain the actual octal mode.
    assert!(
        detail.contains("644") || detail.contains("0o644") || detail.contains("insecure"),
        "expected insecure-permissions error, got: {detail}"
    );
}

#[test]
#[cfg(unix)]
fn mode_0o640_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let path = make_file_with_mode(dir.path(), "key.bin", 0o640);
    let err = check_key_file(&path).unwrap_err();
    let detail = format!("{err:?}");
    assert!(
        detail.contains("insecure") || detail.contains("640"),
        "expected insecure-permissions error, got: {detail}"
    );
}

#[test]
#[cfg(unix)]
fn mode_0o600_accepted() {
    let dir = tempfile::tempdir().unwrap();
    let path = make_file_with_mode(dir.path(), "key.bin", 0o600);
    // Must be owned by the current process — tempfile ensures this.
    check_key_file(&path).expect("0o600 owned by self must be accepted");
}

#[test]
#[cfg(unix)]
fn mode_0o400_accepted() {
    let dir = tempfile::tempdir().unwrap();
    let path = make_file_with_mode(dir.path(), "key.bin", 0o400);
    check_key_file(&path).expect("0o400 owned by self must be accepted");
}

#[test]
#[cfg(unix)]
fn symlink_to_0o600_file_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let target = make_file_with_mode(dir.path(), "target.bin", 0o600);
    let link = dir.path().join("link.bin");
    std::os::unix::fs::symlink(&target, &link).unwrap();

    let err = check_key_file(&link).unwrap_err();
    let detail = format!("{err:?}");
    assert!(
        detail.contains("symlink"),
        "expected symlink rejection, got: {detail}"
    );
}

#[test]
#[cfg(unix)]
fn nonexistent_file_returns_error() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("nonexistent.bin");
    assert!(check_key_file(&path).is_err());
}

// Owner-UID check:
// Testing the owner-mismatch case in unit tests would require either
// root privileges (to chown) or a mock of geteuid(), neither of which
// is feasible in standard cargo tests. The runtime check is always
// active; the only unverified case is "file owned by a different UID",
// which requires manual verification or a privileged integration test.
