use super::*;
use crate::config::server::ServerConfig;

#[test]
fn defaults_and_manager_config_conversion() {
    let settings = CheckpointSettings::default();
    assert_eq!(settings.max_wal_size_mb, 256);
    assert_eq!(settings.max_wal_size_bytes(), 256 * 1024 * 1024);

    let manager = settings
        .to_manager_config()
        .expect("default CheckpointSettings converts cleanly");
    assert_eq!(manager.max_wal_bytes(), 256 * 1024 * 1024);
}

#[test]
fn max_wal_size_bytes_saturates_on_overflow() {
    let settings = CheckpointSettings {
        max_wal_size_mb: u64::MAX,
        ..Default::default()
    };
    assert_eq!(settings.max_wal_size_bytes(), u64::MAX);
}

#[test]
fn zero_max_wal_size_mb_is_rejected_by_domain_and_manager_config() {
    let cfg: ServerConfig =
        toml::from_str("[checkpoint]\nmax_wal_size_mb = 0\n").expect("deserialize");
    let err = cfg.validate().unwrap_err();
    assert!(
        err.to_string().contains("checkpoint.max_wal_size_mb"),
        "{err}"
    );

    let mgr_err = cfg.checkpoint.to_manager_config().unwrap_err();
    assert!(
        mgr_err.to_string().contains("checkpoint.max_wal_size_mb"),
        "{mgr_err}"
    );
}
