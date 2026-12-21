use super::*;

#[test]
fn regen_reissues_cert_under_existing_ca() {
    // Bootstrap a fresh CA, persist ca.crt + ca.key + node.{crt,key},
    // then call `run` and verify node.crt changed while ca.crt stayed
    // identical.
    let td = tempfile::tempdir().unwrap();
    let data_dir = td.path();
    let tls_dir = data_dir.join("tls");
    fs::create_dir_all(&tls_dir).unwrap();

    let (ca, creds) =
        nodedb_cluster::generate_node_credentials_multi_san(&["node-1", SNI_HOSTNAME]).unwrap();
    write_pem_cert(&tls_dir, "ca.crt", ca.cert_der().as_ref()).unwrap();
    write_pem_key(&tls_dir, "ca.key", &ca.key_pair_pkcs8_der()).unwrap();
    write_pem_cert(&tls_dir, "node.crt", creds.cert.as_ref()).unwrap();
    write_pem_key(&tls_dir, "node.key", creds.key.secret_der()).unwrap();
    // cluster_secret.bin isn't needed by regen-certs but exists in a real deployment.
    fs::write(tls_dir.join("cluster_secret.bin"), [0u8; 32]).unwrap();
    pem_io::set_private_key_perms(&tls_dir.join("cluster_secret.bin")).unwrap();

    let old_ca_bytes = fs::read(tls_dir.join("ca.crt")).unwrap();
    let old_node_bytes = fs::read(tls_dir.join("node.crt")).unwrap();

    run(data_dir, 1).unwrap();

    let new_ca_bytes = fs::read(tls_dir.join("ca.crt")).unwrap();
    let new_node_bytes = fs::read(tls_dir.join("node.crt")).unwrap();

    assert_eq!(old_ca_bytes, new_ca_bytes, "ca.crt must be unchanged");
    assert_ne!(old_node_bytes, new_node_bytes, "node.crt must be reissued");
}

#[test]
fn regen_errors_when_ca_key_missing() {
    let td = tempfile::tempdir().unwrap();
    let data_dir = td.path();
    let tls_dir = data_dir.join("tls");
    fs::create_dir_all(&tls_dir).unwrap();
    let (ca, _) = nodedb_cluster::generate_node_credentials_multi_san(&["node-1"]).unwrap();
    write_pem_cert(&tls_dir, "ca.crt", ca.cert_der().as_ref()).unwrap();
    // Deliberately no ca.key.
    let err = run(data_dir, 1).unwrap_err();
    assert!(err.contains("CA private key not found"), "got: {err}");
}
