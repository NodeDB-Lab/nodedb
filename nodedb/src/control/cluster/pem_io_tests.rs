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
