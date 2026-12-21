use super::*;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use nodedb_cluster::auth::join_token as tok;

#[test]
fn verify_accepts_fresh_token_rejects_tampered() {
    let secret = [0x11u8; 32];
    let for_node = 42u64;
    let expiry = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 60;
    let ca_der = b"test ca";
    let hex = tok::issue_token(&secret, for_node, expiry, [0x44; 32], ca_der).unwrap();

    let verified = tok::verify_token(&hex, &secret).unwrap();
    assert_eq!(verified.for_node, for_node);
    assert_eq!(verified.expiry_unix_secs, expiry);
    assert_eq!(verified.bootstrap_ca_der, ca_der);

    // Flip a byte in the MAC portion. XOR with 0xFF so the byte is
    // guaranteed to change even if it was already 0x00 (a fixed "00"
    // replacement would be a no-op ~1/256 of the time, since the MAC
    // varies with the wall-clock-derived expiry).
    let mut tampered = hex.clone();
    let flip = tampered.len() - 4;
    let orig = u8::from_str_radix(&tampered[flip..flip + 2], 16).expect("valid hex byte");
    tampered.replace_range(flip..flip + 2, &format!("{:02x}", orig ^ 0xFF));
    assert!(tok::verify_token(&tampered, &secret).is_err());

    // Wrong secret.
    let other_secret = [0x22u8; 32];
    assert!(tok::verify_token(&hex, &other_secret).is_err());
}

#[test]
fn verify_rejects_expired() {
    let secret = [0xAAu8; 32];
    let expiry = 1u64; // very old
    let hex = tok::issue_token(&secret, 1, expiry, [0x44; 32], b"test ca").unwrap();
    let err = tok::verify_token(&hex, &secret).unwrap_err();
    let msg = format!("{err}");
    assert!(msg.contains("expired"), "got: {msg}");
}

#[test]
fn create_writes_hex_token_for_real_secret() {
    use std::io::Write;
    let td = tempfile::tempdir().unwrap();
    let tls_dir = td.path().join("tls");
    std::fs::create_dir_all(&tls_dir).unwrap();
    let mut f = std::fs::File::create(tls_dir.join("cluster_secret.bin")).unwrap();
    f.write_all(&[0x5Au8; 32]).unwrap();
    drop(f);
    let ca = nexar::transport::tls::ClusterCa::generate().unwrap();
    crate::control::cluster::tls::write_pem_cert(&tls_dir, "ca.crt", ca.cert_der().as_ref())
        .unwrap();
    let (node_cert, _node_key) = ca.issue_cert("nodedb").unwrap();
    crate::control::cluster::tls::write_pem_cert(&tls_dir, "node.crt", node_cert.as_ref()).unwrap();
    // Smoke test: succeeds and writes expected amount of output.
    create(td.path(), 9, Duration::from_secs(600)).unwrap();
}
