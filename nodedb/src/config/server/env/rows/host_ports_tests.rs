use super::super::super::apply_env_overrides;
use super::*;

#[test]
fn env_data_dir_override() {
    unsafe { std::env::set_var("NODEDB_DATA_DIR", "/tmp/test-nodedb") };
    let mut cfg = ServerConfig::default();
    apply_env_overrides(&mut cfg).expect("a valid data dir must apply");
    assert_eq!(
        cfg.server.data_dir,
        std::path::PathBuf::from("/tmp/test-nodedb")
    );
    unsafe { std::env::remove_var("NODEDB_DATA_DIR") };
}

#[test]
fn env_sync_port_overrides() {
    unsafe { std::env::set_var("NODEDB_PORT_SYNC", "19090") };
    let mut cfg = ServerConfig::default();
    apply_env_overrides(&mut cfg).expect("a valid sync port must apply");
    assert_eq!(cfg.server.ports.sync, 19090);
    unsafe { std::env::remove_var("NODEDB_PORT_SYNC") };
}
