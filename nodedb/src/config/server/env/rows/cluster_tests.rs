use super::super::super::apply_env_overrides;
use super::*;
use crate::config::server::ClusterSettings;

fn make_cluster(node_id: u64) -> ClusterSettings {
    ClusterSettings {
        node_id,
        listen: "0.0.0.0:9400".parse().expect("listen address"),
        seed_nodes: vec!["127.0.0.1:9400".parse().expect("seed address")],
        num_groups: 4,
        replication_factor: 3,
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

#[test]
fn env_cluster_overrides() {
    unsafe {
        std::env::set_var("NODEDB_NODE_ID", "42");
        std::env::set_var("NODEDB_SEED_NODES", "10.0.0.1:9400,10.0.0.2:9400");
        std::env::set_var("NODEDB_SWIM_LISTEN", "10.0.0.1:9501");
    }
    let mut cfg = ServerConfig {
        cluster: Some(make_cluster(1)),
        ..Default::default()
    };
    apply_env_overrides(&mut cfg).expect("valid cluster overrides must apply");
    let cluster = cfg.cluster.as_ref().expect("cluster section");
    assert_eq!(
        cluster.node_id, 42,
        "NODEDB_NODE_ID=42 must override node_id"
    );
    assert_eq!(
        cluster.seed_nodes.len(),
        2,
        "both seed addresses must apply"
    );
    assert_eq!(cluster.seed_nodes[0].to_string(), "10.0.0.1:9400");
    assert_eq!(cluster.seed_nodes[1].to_string(), "10.0.0.2:9400");
    assert_eq!(
        cluster.swim_listen.map(|a| a.to_string()).as_deref(),
        Some("10.0.0.1:9501"),
        "NODEDB_SWIM_LISTEN must override swim_listen"
    );
    unsafe {
        std::env::remove_var("NODEDB_NODE_ID");
        std::env::remove_var("NODEDB_SEED_NODES");
        std::env::remove_var("NODEDB_SWIM_LISTEN");
    }
}
