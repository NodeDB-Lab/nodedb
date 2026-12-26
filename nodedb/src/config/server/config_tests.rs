use super::*;
use crate::config::server::apply_env_overrides;
use crate::config::server::log_format::LogFormat;
use crate::config::server::test_support::with_var;
use std::net::{IpAddr, Ipv4Addr};

#[test]
fn default_config_valid() {
    let cfg = ServerConfig::default();
    assert_eq!(cfg.server.host, IpAddr::V4(Ipv4Addr::LOCALHOST));
    assert_eq!(cfg.server.ports.native, 6433);
    assert_eq!(cfg.server.ports.pgwire, 6432);
    assert_eq!(cfg.server.ports.http, 6480);
    assert_eq!(cfg.server.ports.sync, 9090);
    assert!(cfg.server.ports.resp.is_none());
    assert!(cfg.server.ports.ilp.is_none());
    assert!(cfg.server.data_plane_cores >= 1);
    assert_eq!(
        cfg.server.memory_limit,
        super::super::memory_detect::default_memory_limit()
    );
    assert!(cfg.server.memory_limit >= super::super::memory_detect::MIN_MEMORY_LIMIT);
    let budgets = cfg.engines.to_byte_budgets(cfg.server.memory_limit);
    for &engine in nodedb_mem::EngineId::ALL {
        assert!(budgets.get(engine) > 0, "{engine} has a zero byte budget");
    }
}

#[test]
fn config_roundtrip() {
    let cfg = ServerConfig::default();
    let toml_str = toml::to_string_pretty(&cfg).expect("serialize");
    let _parsed: ServerConfig = toml::from_str(&toml_str).expect("deserialize");
}

#[test]
fn log_format_default_is_text() {
    let cfg = ServerConfig::default();
    assert_eq!(cfg.server.log_format, LogFormat::Text);
}

fn config_toml_with_log_format(value: &str) -> String {
    format!("[server]\nlog_format = {value}\n")
}

#[test]
fn log_format_toml_text_parses() {
    let raw = config_toml_with_log_format("\"text\"");
    let cfg: ServerConfig = toml::from_str(&raw).expect("deserialize");
    assert_eq!(cfg.server.log_format, LogFormat::Text);
}

#[test]
fn log_format_toml_json_parses() {
    let raw = config_toml_with_log_format("\"json\"");
    let cfg: ServerConfig = toml::from_str(&raw).expect("deserialize");
    assert_eq!(cfg.server.log_format, LogFormat::Json);
}

#[test]
fn log_format_toml_unknown_rejected() {
    let raw = config_toml_with_log_format("\"yaml\"");
    let result: Result<ServerConfig, _> = toml::from_str(&raw);
    assert!(result.is_err(), "unknown log_format value must be rejected");
}

/// The image ships `NODEDB_HOST=0.0.0.0`; sync took it and refused to
/// bind, so `docker run` exited 1 before serving anything.
#[test]
fn routable_host_keeps_sync_on_loopback() {
    let mut cfg = ServerConfig::default();
    cfg.server.host = IpAddr::V4(Ipv4Addr::UNSPECIFIED);

    assert!(
        cfg.sync_addr().ip().is_loopback(),
        "routable server.host must not move sync off loopback: {}",
        cfg.sync_addr()
    );
    // The others must still bind it, or port mapping breaks instead.
    assert_eq!(cfg.pgwire_addr().ip(), IpAddr::V4(Ipv4Addr::UNSPECIFIED));
    assert_eq!(cfg.http_addr().ip(), IpAddr::V4(Ipv4Addr::UNSPECIFIED));
    assert_eq!(cfg.native_addr().ip(), IpAddr::V4(Ipv4Addr::UNSPECIFIED));
}

/// A config that booted before keeps its exact address: a client reaching
/// sync at `[::1]:9090` must not be moved to `127.0.0.1`.
#[test]
fn loopback_host_is_passed_through_unchanged() {
    for host in [
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        IpAddr::V6(std::net::Ipv6Addr::LOCALHOST),
        IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2)),
    ] {
        let mut cfg = ServerConfig::default();
        cfg.server.host = host;
        assert_eq!(
            cfg.sync_addr().ip(),
            host,
            "a loopback server.host must reach sync unchanged"
        );
    }
}

/// An explicit routable `sync_host` must fail at bind, not be rewritten
/// to loopback and appear to work.
#[test]
fn explicit_sync_host_is_not_rewritten() {
    let mut cfg = ServerConfig::default();
    cfg.server.host = IpAddr::V4(Ipv4Addr::UNSPECIFIED);
    cfg.server.sync_host = Some(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 5)));

    assert_eq!(cfg.sync_addr().ip(), IpAddr::V4(Ipv4Addr::new(10, 0, 0, 5)));
}

fn write_temp_config(name: &str, contents: &str) -> std::path::PathBuf {
    let path = std::env::temp_dir().join(name);
    std::fs::write(&path, contents).expect("write temp config");
    path
}

#[test]
fn from_file_expands_a_quoted_string_placeholder() {
    with_var(
        "NODEDB_TEST_DATA_DIR_PLACEHOLDER",
        "/var/lib/nodedb-test",
        || {
            let path = write_temp_config(
                "nodedb-env-expand-quoted.toml",
                "[server]\ndata_dir = \"${NODEDB_TEST_DATA_DIR_PLACEHOLDER}\"\n",
            );
            let cfg = ServerConfig::from_file(&path).expect("load config");
            std::fs::remove_file(&path).ok();
            assert_eq!(
                cfg.server.data_dir,
                std::path::PathBuf::from("/var/lib/nodedb-test")
            );
        },
    );
}

#[test]
fn from_file_expands_an_unquoted_numeric_placeholder() {
    with_var("NODEDB_TEST_PGWIRE_PLACEHOLDER", "16432", || {
        let path = write_temp_config(
            "nodedb-env-expand-numeric.toml",
            "[server.ports]\npgwire = ${NODEDB_TEST_PGWIRE_PLACEHOLDER}\n",
        );
        let cfg = ServerConfig::from_file(&path).expect("load config");
        std::fs::remove_file(&path).ok();
        assert_eq!(cfg.server.ports.pgwire, 16432);
    });
}

#[test]
fn from_file_unset_var_fails_before_the_toml_parse() {
    unsafe { std::env::remove_var("NODEDB_TEST_UNSET_PLACEHOLDER") };
    let path = write_temp_config(
        "nodedb-env-expand-unset.toml",
        "[server]\ndata_dir = \"${NODEDB_TEST_UNSET_PLACEHOLDER}\"\n",
    );
    let err = ServerConfig::from_file(&path).unwrap_err();
    std::fs::remove_file(&path).ok();
    let msg = err.to_string();
    assert!(msg.contains("NODEDB_TEST_UNSET_PLACEHOLDER"), "{msg}");
    assert!(!msg.contains("invalid TOML config"), "{msg}");
}

/// The environment gate rejects a zero core count. A TOML file reaches the
/// same field without passing that gate, so the bound holds here too.
#[test]
fn from_file_rejects_zero_data_plane_cores() {
    let path = write_temp_config(
        "nodedb-domain-zero-cores.toml",
        "[server]\ndata_plane_cores = 0\n",
    );
    let err = ServerConfig::from_file(&path).unwrap_err();
    std::fs::remove_file(&path).ok();
    let msg = err.to_string();
    assert!(msg.contains("server.data_plane_cores"), "{msg}");
    assert!(msg.contains("positive integer"), "{msg}");
}

#[test]
fn from_file_rejects_scope_expiry_below_the_floor() {
    let path = write_temp_config(
        "nodedb-domain-expiry-floor.toml",
        "[tuning.maintenance]\nscope_expiry_interval_secs = 5\n",
    );
    let err = ServerConfig::from_file(&path).unwrap_err();
    std::fs::remove_file(&path).ok();
    let msg = err.to_string();
    assert!(
        msg.contains("tuning.maintenance.scope_expiry_interval_secs"),
        "{msg}"
    );
    assert!(msg.contains("at least 10 seconds"), "{msg}");
}

/// The RPC timeout is the QUIC idle timeout, so one under its floor is
/// refused at startup.
#[test]
fn from_file_rejects_an_rpc_timeout_below_the_floor() {
    let path = write_temp_config(
        "nodedb-domain-rpc-timeout.toml",
        "[tuning.cluster_transport]\nrpc_timeout_secs = 0\n",
    );
    let err = ServerConfig::from_file(&path).unwrap_err();
    std::fs::remove_file(&path).ok();
    let msg = err.to_string();
    assert!(
        msg.contains("tuning.cluster_transport.rpc_timeout_secs"),
        "{msg}"
    );
    assert!(msg.contains("at least 500 ms"), "{msg}");
}

#[test]
fn from_file_rejects_a_wal_write_buffer_under_the_floor() {
    let path = write_temp_config(
        "nodedb-domain-wal-buffer.toml",
        "[tuning.wal]\nwrite_buffer_size = 4096\n",
    );
    let err = ServerConfig::from_file(&path).unwrap_err();
    std::fs::remove_file(&path).ok();
    let msg = err.to_string();
    assert!(msg.contains("tuning.wal.write_buffer_size"), "{msg}");
}

#[test]
fn from_file_rejects_a_zero_calvin_backlog() {
    let path = write_temp_config(
        "nodedb-domain-calvin-backlog.toml",
        "[tuning.calvin]\nmax_inflight_backlog = 0\n",
    );
    let err = ServerConfig::from_file(&path).unwrap_err();
    std::fs::remove_file(&path).ok();
    let msg = err.to_string();
    assert!(msg.contains("tuning.calvin.max_inflight_backlog"), "{msg}");
    assert!(msg.contains("positive integer"), "{msg}");
}

#[test]
fn from_file_rejects_a_zero_calvin_restage_bound() {
    let path = write_temp_config(
        "nodedb-domain-calvin-restage.toml",
        "[tuning.calvin]\nrestage_attempts = 0\n",
    );
    let err = ServerConfig::from_file(&path).unwrap_err();
    std::fs::remove_file(&path).ok();
    let msg = err.to_string();
    assert!(msg.contains("tuning.calvin.restage_attempts"), "{msg}");
    assert!(msg.contains("positive integer"), "{msg}");
}

#[test]
fn from_file_rejects_a_calvin_stall_warning_below_the_floor() {
    let path = write_temp_config(
        "nodedb-domain-calvin-stall.toml",
        "[tuning.calvin]\nverdict_stall_warn_ms = 3\n",
    );
    let err = ServerConfig::from_file(&path).unwrap_err();
    std::fs::remove_file(&path).ok();
    let msg = err.to_string();
    assert!(msg.contains("tuning.calvin.verdict_stall_warn_ms"), "{msg}");
    assert!(msg.contains("at least 4 milliseconds"), "{msg}");
}

#[test]
fn from_file_reads_the_calvin_section() {
    let path = write_temp_config(
        "nodedb-domain-calvin-ok.toml",
        "[tuning.calvin]\nmax_inflight_backlog = 256\ncatch_up_window = 64\n",
    );
    let cfg = ServerConfig::from_file(&path).expect("valid calvin section");
    std::fs::remove_file(&path).ok();
    assert_eq!(cfg.tuning.calvin.max_inflight_backlog, 256);
    assert_eq!(cfg.tuning.calvin.catch_up_window, 64);
    assert_eq!(cfg.tuning.calvin.channel_capacity, 512);
}

#[test]
fn from_file_rejects_a_redo_entry_size_past_the_rpc_frame() {
    let path = write_temp_config(
        "nodedb-domain-redo-entry-large.toml",
        "[tuning.calvin]\nmax_redo_entry_bytes = 67108864\n",
    );
    let err = ServerConfig::from_file(&path).unwrap_err();
    std::fs::remove_file(&path).ok();
    let msg = err.to_string();
    assert!(msg.contains("tuning.calvin.max_redo_entry_bytes"), "{msg}");
    assert!(msg.contains("RPC frame limit"), "{msg}");
}

#[test]
fn from_file_rejects_a_zero_redo_entry_size() {
    let path = write_temp_config(
        "nodedb-domain-redo-entry-zero.toml",
        "[tuning.calvin]\nmax_redo_entry_bytes = 0\n",
    );
    let err = ServerConfig::from_file(&path).unwrap_err();
    std::fs::remove_file(&path).ok();
    let msg = err.to_string();
    assert!(msg.contains("tuning.calvin.max_redo_entry_bytes"), "{msg}");
}

#[test]
fn from_file_rejects_an_open_redo_cap_below_one_entry() {
    let path = write_temp_config(
        "nodedb-domain-redo-open-cap.toml",
        "[tuning.calvin]\nmax_redo_entry_bytes = 1048576\nmax_open_redo_bytes = 65536\n",
    );
    let err = ServerConfig::from_file(&path).unwrap_err();
    std::fs::remove_file(&path).ok();
    let msg = err.to_string();
    assert!(msg.contains("tuning.calvin.max_open_redo_bytes"), "{msg}");
}

#[test]
fn from_file_reads_the_redo_sizes() {
    let path = write_temp_config(
        "nodedb-domain-redo-ok.toml",
        "[tuning.calvin]\nmax_redo_entry_bytes = 65536\nmax_open_redo_bytes = 1048576\n",
    );
    let cfg = ServerConfig::from_file(&path).expect("valid redo sizes");
    std::fs::remove_file(&path).ok();
    assert_eq!(cfg.tuning.calvin.max_redo_entry_bytes, 65_536);
    assert_eq!(cfg.tuning.calvin.max_open_redo_bytes, 1_048_576);
}

#[test]
fn from_file_rejects_a_redo_stream_batch_below_its_floor() {
    let path = write_temp_config(
        "nodedb-domain-redo-batch-small.toml",
        "[tuning.calvin]\nredo_stream_batch_bytes = 1024\n",
    );
    let err = ServerConfig::from_file(&path).unwrap_err();
    std::fs::remove_file(&path).ok();
    let msg = err.to_string();
    assert!(
        msg.contains("tuning.calvin.redo_stream_batch_bytes"),
        "{msg}"
    );
}

#[test]
fn from_file_reads_the_redo_stream_batch() {
    let path = write_temp_config(
        "nodedb-domain-redo-batch-ok.toml",
        "[tuning.calvin]\nredo_stream_batch_bytes = 16384\n",
    );
    let cfg = ServerConfig::from_file(&path).expect("valid redo stream batch");
    std::fs::remove_file(&path).ok();
    assert_eq!(cfg.tuning.calvin.redo_stream_batch_bytes, 16_384);
}

/// Every shipped default satisfies every bound the gate enforces.
#[test]
fn the_compiled_defaults_are_in_domain() {
    ServerConfig::default().validate().expect("defaults valid");
}

#[test]
fn from_file_env_override_wins_over_an_expanded_value() {
    with_var(
        "NODEDB_TEST_OVERRIDE_PLACEHOLDER",
        "/from-placeholder",
        || {
            with_var("NODEDB_DATA_DIR", "/from-override", || {
                let path = write_temp_config(
                    "nodedb-env-expand-override.toml",
                    "[server]\ndata_dir = \"${NODEDB_TEST_OVERRIDE_PLACEHOLDER}\"\n",
                );
                let mut cfg = ServerConfig::from_file(&path).expect("load config");
                std::fs::remove_file(&path).ok();
                assert_eq!(
                    cfg.server.data_dir,
                    std::path::PathBuf::from("/from-placeholder")
                );
                apply_env_overrides(&mut cfg).expect("apply overrides");
                assert_eq!(
                    cfg.server.data_dir,
                    std::path::PathBuf::from("/from-override")
                );
            });
        },
    );
}

#[test]
fn unknown_top_level_table_rejected() {
    // The misplaced `[server_typo]` table must surface, not be silently ignored.
    let raw = "[server]\n\n[server_typo]\nfoo = 1\n";
    let err = toml::from_str::<ServerConfig>(raw).unwrap_err().to_string();
    assert!(
        err.contains("unknown field") || err.contains("server_typo"),
        "unexpected error: {err}"
    );
}

/// A startup bound written at `[server]` is rejected with the path that is
/// read named, not serde's full valid-field list.
#[test]
fn from_file_rejects_a_startup_bound_at_the_server_path() {
    let path = write_temp_config(
        "nodedb-server-path-startup-bound.toml",
        "[server]\nraft_ready_timeout_ms = 300000\n",
    );
    let err = ServerConfig::from_file(&path).unwrap_err();
    std::fs::remove_file(&path).ok();
    let msg = err.to_string();
    assert!(msg.contains("tuning.startup"), "{msg}");
    assert!(msg.contains("raft_ready_timeout_ms"), "{msg}");
}

/// The data-group bound is rejected at the same path.
#[test]
fn from_file_rejects_a_data_group_bound_at_the_server_path() {
    let path = write_temp_config(
        "nodedb-server-path-recovery-bound.toml",
        "[server]\ndata_group_recovery_timeout_ms = 600000\n",
    );
    let err = ServerConfig::from_file(&path).unwrap_err();
    std::fs::remove_file(&path).ok();
    let msg = err.to_string();
    assert!(msg.contains("tuning.startup"), "{msg}");
    assert!(msg.contains("data_group_recovery_timeout_ms"), "{msg}");
}

/// Both boot bounds live under `[tuning.startup]`; the other bound keeps
/// its default when only one is set.
#[test]
fn from_file_reads_the_startup_bounds_from_tuning() {
    let path = write_temp_config(
        "nodedb-startup-tuning.toml",
        "[tuning.startup]\ndata_group_recovery_timeout_ms = 1234000\n",
    );
    let cfg = ServerConfig::from_file(&path).expect("load config");
    std::fs::remove_file(&path).ok();
    assert_eq!(cfg.tuning.startup.data_group_recovery_timeout_ms, 1_234_000);
    assert_eq!(cfg.tuning.startup.raft_ready_timeout_ms, 30_000);
}

/// Neither bound is accepted outside the range a boot can wait for: zero
/// fails every boot on its first poll, `86400001` is past the stated ceiling,
/// and `u64::MAX` is not a bound at all. The message names the key, the value
/// and the range, so the operator does not have to read the source.
#[test]
fn from_file_rejects_a_startup_bound_out_of_range() {
    for field in ["raft_ready_timeout_ms", "data_group_recovery_timeout_ms"] {
        for value in ["0", "86400001", "18446744073709551615"] {
            let path = write_temp_config(
                "nodedb-startup-bound-out-of-range.toml",
                &format!("[tuning.startup]\n{field} = {value}\n"),
            );
            let err = ServerConfig::from_file(&path).unwrap_err();
            std::fs::remove_file(&path).ok();
            let msg = err.to_string();
            assert!(
                msg.contains(field),
                "the message must name the key for {field} = {value}: {msg}"
            );
            assert!(
                msg.contains(&format!(
                    "invalid value '{value}' for tuning.startup.{field}"
                )),
                "the message must name the value and the key for {field} = {value}: {msg}"
            );
            assert!(
                msg.contains("86400000"),
                "the message must name the accepted range: {msg}"
            );
        }
    }
}

/// Both ends of the accepted range load, and the value arrives intact.
#[test]
fn from_file_accepts_the_ends_of_the_startup_bound_range() {
    for value in [1u64, 86_400_000] {
        let path = write_temp_config(
            "nodedb-startup-bound-in-range.toml",
            &format!("[tuning.startup]\nraft_ready_timeout_ms = {value}\n"),
        );
        let cfg = ServerConfig::from_file(&path).expect("a bound in range loads");
        std::fs::remove_file(&path).ok();
        assert_eq!(cfg.tuning.startup.raft_ready_timeout_ms, value);
    }
}

#[test]
fn server_subsections_reject_unknown_fields() {
    for toml_body in [
        "[retention]\nunknown_key = 1\n",
        "[scheduler]\nunknown_key = 1\n",
        "[snapshot_storage]\nunknown_key = 1\n",
        "[checkpoint]\nunknown_key = 1\n",
        "[cold_storage]\nunknown_key = 1\n",
        "[cluster]\nnode_id = 1\nlisten = \"127.0.0.1:9400\"\nseed_nodes = [\"127.0.0.1:9400\"]\nunknown_key = 1\n",
        "[cluster]\nnode_id = 1\nlisten = \"127.0.0.1:9400\"\nseed_nodes = [\"127.0.0.1:9400\"]\n[cluster.tls]\ncert = \"a\"\nkey = \"b\"\nca = \"c\"\nunknown_key = 1\n",
    ] {
        assert!(
            toml::from_str::<ServerConfig>(toml_body).is_err(),
            "expected unknown field rejection for:\n{toml_body}"
        );
    }
}
