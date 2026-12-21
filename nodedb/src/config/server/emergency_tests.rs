use super::*;

#[test]
fn the_default_section_is_valid_and_keeps_break_glass_off() {
    let settings = EmergencySettings::default();
    settings.validate().expect("valid");
    assert!(settings.break_glass_key_file.is_empty());
    assert_eq!(settings.lockdown_default_mode, LockdownDefaultMode::Persist);
}

#[test]
fn a_short_key_file_is_refused() {
    let dir = tempfile::tempdir().expect("dir");
    let path = dir.path().join("key");
    std::fs::write(&path, "short").expect("write");
    let settings = EmergencySettings {
        break_glass_key_file: path.display().to_string(),
        ..Default::default()
    };
    let error = settings.validate().expect_err("short key").to_string();
    assert!(error.contains("fewer than 32 bytes"), "{error}");
}

#[test]
fn a_long_key_file_is_accepted_and_a_missing_one_is_refused() {
    let dir = tempfile::tempdir().expect("dir");
    let path = dir.path().join("key");
    std::fs::write(&path, "k".repeat(48)).expect("write");
    let mut settings = EmergencySettings {
        break_glass_key_file: path.display().to_string(),
        ..Default::default()
    };
    settings.validate().expect("long key");
    settings.break_glass_key_file = dir.path().join("missing").display().to_string();
    assert!(settings.validate().is_err());
}

#[test]
fn a_bad_peer_block_and_zero_failures_are_refused() {
    let settings = EmergencySettings {
        break_glass_allow_from: vec!["not-an-address".into()],
        ..Default::default()
    };
    assert!(settings.validate().is_err());
    let settings = EmergencySettings {
        break_glass_max_failures: 0,
        ..Default::default()
    };
    assert!(settings.validate().is_err());
}

#[test]
fn unlock_requires_parses_both_forms() {
    let plain: EmergencySettings = toml::from_str("unlock_requires = \"superuser\"").expect("p");
    assert_eq!(plain.unlock_requires, UnlockRequires::Superuser);
    let keyed: EmergencySettings =
        toml::from_str("unlock_requires = \"superuser+recovery_key\"").expect("p");
    assert_eq!(
        keyed.unlock_requires,
        UnlockRequires::SuperuserAndRecoveryKey
    );
    assert!(toml::from_str::<EmergencySettings>("unlock_requires = \"anyone\"").is_err());
}

#[test]
fn the_section_parses_from_toml_and_rejects_an_unknown_key() {
    let parsed: EmergencySettings =
        toml::from_str("lockdown_default_mode = \"transient\"").expect("parse");
    assert_eq!(parsed.lockdown_default_mode, LockdownDefaultMode::Transient);
    assert!(toml::from_str::<EmergencySettings>("surprise = 1").is_err());
}
