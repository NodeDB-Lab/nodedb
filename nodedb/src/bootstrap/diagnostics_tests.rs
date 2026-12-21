use super::*;

#[test]
fn reports_live_under_the_configured_data_dir() {
    let dir = reports_dir(Path::new("/srv/nodedb/data"));
    assert_eq!(dir, Path::new("/srv/nodedb/data/diagnostics"));
}

#[test]
fn default_config_does_not_arm_native_crash_capture() {
    let config = ServerConfig::default();
    assert!(
        !config.server.native_crash_dumps,
        "minidumps must be opt-in: they are an unredactable copy of the process's memory"
    );
}
