use super::*;

const COLD: &str = "\n[cold_storage]\nbucket = \"b\"\n";
const KEY: &str = "\n[encryption]\nkey_path = \"/k\"\n";

fn parse(raw: &str) -> ServerConfig {
    toml::from_str(raw).expect("deserialize")
}

#[test]
fn pitr_is_off_by_default() {
    let cfg = ServerConfig::default();
    assert!(!cfg.pitr.enabled);
    assert_eq!(cfg.pitr.base_snapshot_interval_secs, 86_400);
    assert_eq!(cfg.pitr.base_snapshot_retention, 7);
    cfg.validate().expect("PITR off needs no cold storage");
}

#[test]
fn pitr_without_cold_storage_refuses_to_boot() {
    let cfg = parse(&format!("[pitr]\nenabled = true\n{KEY}"));
    let msg = cfg.validate().unwrap_err().to_string();
    assert!(msg.contains("pitr.enabled"), "{msg}");
    assert!(msg.contains("[cold_storage]"), "{msg}");
}

#[test]
fn pitr_without_encryption_refuses_to_boot() {
    let cfg = parse(&format!("[pitr]\nenabled = true\n{COLD}"));
    let msg = cfg.validate().unwrap_err().to_string();
    assert!(msg.contains("[encryption]"), "{msg}");
}

#[test]
fn pitr_with_cold_storage_and_a_key_boots() {
    let cfg = parse(&format!("[pitr]\nenabled = true\n{COLD}{KEY}"));
    cfg.validate()
        .expect("PITR with cold storage and a key is valid");
}

#[test]
fn a_zero_base_snapshot_interval_is_a_config_error() {
    let cfg = parse(&format!(
        "[pitr]\nenabled = true\nbase_snapshot_interval_secs = 0\n{COLD}{KEY}"
    ));
    match cfg.validate() {
        Err(crate::Error::Config { detail }) => {
            assert!(
                detail.contains("pitr.base_snapshot_interval_secs"),
                "{detail}"
            );
        }
        other => panic!("expected a config error, got {other:?}"),
    }
}

#[test]
fn a_zero_base_snapshot_retention_is_a_config_error() {
    let cfg = parse("[pitr]\nbase_snapshot_retention = 0\n");
    match cfg.validate() {
        Err(crate::Error::Config { detail }) => {
            assert!(detail.contains("pitr.base_snapshot_retention"), "{detail}");
        }
        other => panic!("expected a config error, got {other:?}"),
    }
}

#[test]
fn from_file_applies_the_pitr_gate() {
    let path = std::env::temp_dir().join("nodedb-pitr-gate.toml");
    std::fs::write(&path, "[pitr]\nenabled = true\n").expect("write temp config");
    let err = ServerConfig::from_file(&path).unwrap_err();
    std::fs::remove_file(&path).ok();
    assert!(err.to_string().contains("[cold_storage]"), "{err}");
}

#[test]
fn unknown_pitr_field_rejected() {
    let result: Result<ServerConfig, _> = toml::from_str("[pitr]\nenable = true\n");
    assert!(result.is_err(), "a misspelled pitr field must be rejected");
}
