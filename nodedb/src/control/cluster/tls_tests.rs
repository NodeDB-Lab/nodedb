use super::*;
use std::net::SocketAddr;

fn settings(node_id: u64, listen: SocketAddr, seeds: Vec<SocketAddr>) -> ClusterSettings {
    ClusterSettings {
        node_id,
        listen,
        seed_nodes: seeds,
        num_groups: 1,
        replication_factor: 1,
        force_bootstrap: false,
        tls: None,
        max_active_sessions: 0,
        login_attempts_per_ip_per_min: 30,
        login_attempts_per_user_per_min: 10,
        insecure_transport: false,
        log_compaction_threshold: None,
        join_retry_max_attempts: 8,
        join_retry_max_backoff_secs: 32,
        swim_listen: None,
    }
}

#[tokio::test]
async fn insecure_flag_short_circuits() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = settings(1, "127.0.0.1:9400".parse().unwrap(), vec![]);
    s.insecure_transport = true;
    let creds = resolve_credentials(&s, dir.path()).await.unwrap();
    assert!(creds.is_insecure());
}

#[tokio::test]
async fn bootstraps_first_seed_when_no_creds_provided() {
    let dir = tempfile::tempdir().unwrap();
    let addr: SocketAddr = "10.0.0.1:9400".parse().unwrap();
    let s = settings(1, addr, vec![addr]);
    let creds = resolve_credentials(&s, dir.path()).await.unwrap();
    assert!(!creds.is_insecure());
    assert!(dir.path().join(TLS_SUBDIR).join(CA_CERT_FILE).exists());
    assert!(dir.path().join(TLS_SUBDIR).join(NODE_CERT_FILE).exists());
    assert!(dir.path().join(TLS_SUBDIR).join(NODE_KEY_FILE).exists());
}

#[tokio::test]
async fn reloads_credentials_on_restart() {
    let dir = tempfile::tempdir().unwrap();
    let addr: SocketAddr = "10.0.0.1:9400".parse().unwrap();
    let s = settings(1, addr, vec![addr]);
    // First run bootstraps.
    let _ = resolve_credentials(&s, dir.path()).await.unwrap();
    // Second run loads from disk without re-generating.
    let ca_before = fs::read(dir.path().join(TLS_SUBDIR).join(CA_CERT_FILE)).unwrap();
    let creds2 = resolve_credentials(&s, dir.path()).await.unwrap();
    assert!(!creds2.is_insecure());
    let ca_after = fs::read(dir.path().join(TLS_SUBDIR).join(CA_CERT_FILE)).unwrap();
    assert_eq!(
        ca_before, ca_after,
        "CA should not be regenerated on restart"
    );
}

#[tokio::test]
async fn joining_node_without_creds_errors() {
    let dir = tempfile::tempdir().unwrap();
    let self_addr: SocketAddr = "10.0.0.2:9400".parse().unwrap();
    let first_seed: SocketAddr = "10.0.0.1:9400".parse().unwrap();
    let s = settings(2, self_addr, vec![first_seed, self_addr]);
    let err = resolve_credentials(&s, dir.path()).await.unwrap_err();
    assert!(
        err.to_string().contains("TLS credentials not found"),
        "expected missing-creds error, got: {err}"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn bootstrapped_key_is_mode_0600() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let addr: SocketAddr = "10.0.0.1:9400".parse().unwrap();
    let s = settings(1, addr, vec![addr]);
    let _ = resolve_credentials(&s, dir.path()).await.unwrap();
    let key_path = dir.path().join(TLS_SUBDIR).join(NODE_KEY_FILE);
    let mode = fs::metadata(&key_path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600, "key file must be 0600, got {:o}", mode);
    let secret_path = dir.path().join(TLS_SUBDIR).join(CLUSTER_SECRET_FILE);
    let mode = fs::metadata(&secret_path).unwrap().permissions().mode() & 0o777;
    assert_eq!(
        mode, 0o600,
        "cluster_secret.bin must be 0600, got {:o}",
        mode
    );
}

#[cfg(unix)]
#[tokio::test]
async fn refuses_to_load_world_readable_key() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let addr: SocketAddr = "10.0.0.1:9400".parse().unwrap();
    let s = settings(1, addr, vec![addr]);
    // First run bootstraps with tight perms.
    let _ = resolve_credentials(&s, dir.path()).await.unwrap();
    // Simulate an operator (or a careless tarball) loosening perms.
    let key_path = dir.path().join(TLS_SUBDIR).join(NODE_KEY_FILE);
    fs::set_permissions(&key_path, fs::Permissions::from_mode(0o644)).unwrap();
    // Second run must refuse to load.
    let err = resolve_credentials(&s, dir.path()).await.unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("refusing to start") && msg.contains("0644"),
        "expected strict-perms error, got: {msg}"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn refuses_to_load_group_readable_cluster_secret() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let addr: SocketAddr = "10.0.0.1:9400".parse().unwrap();
    let s = settings(1, addr, vec![addr]);
    let _ = resolve_credentials(&s, dir.path()).await.unwrap();
    let secret_path = dir.path().join(TLS_SUBDIR).join(CLUSTER_SECRET_FILE);
    fs::set_permissions(&secret_path, fs::Permissions::from_mode(0o640)).unwrap();
    let err = resolve_credentials(&s, dir.path()).await.unwrap_err();
    assert!(err.to_string().contains("refusing to start"));
}
