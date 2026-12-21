use super::*;

fn insecure_settings(listen: &str) -> ClusterSettings {
    let listen = listen.parse().unwrap();
    ClusterSettings {
        node_id: 1,
        listen,
        seed_nodes: vec![listen],
        num_groups: 1,
        replication_factor: 1,
        force_bootstrap: false,
        tls: None,
        max_active_sessions: 0,
        login_attempts_per_ip_per_min: 30,
        login_attempts_per_user_per_min: 10,
        insecure_transport: true,
        log_compaction_threshold: None,
        join_retry_max_attempts: 8,
        join_retry_max_backoff_secs: 32,
        swim_listen: None,
    }
}

#[test]
fn insecure_transport_rejects_public_and_unspecified_binds() {
    for listen in ["0.0.0.0:9400", "8.8.8.8:9400", "[::]:9400"] {
        assert!(insecure_settings(listen).validate().is_err(), "{listen}");
    }
}

#[test]
fn insecure_transport_allows_private_binds() {
    for listen in ["127.0.0.1:9400", "10.0.0.1:9400", "[fd00::1]:9400"] {
        assert!(insecure_settings(listen).validate().is_ok(), "{listen}");
    }
}
