use super::*;

#[test]
fn default_config() {
    let cfg = ObservabilityConfig::default();
    assert!(cfg.promql.enabled);
    assert!(!cfg.otlp.receiver.enabled);
    assert!(!cfg.otlp.export.enabled);
    assert_eq!(cfg.otlp.receiver.http_listen.port(), 4318);
    assert_eq!(cfg.otlp.receiver.grpc_listen.port(), 4317);
    assert_eq!(cfg.otlp.export.metrics_interval_secs, 15);
}

#[test]
fn validate_default_config() {
    let cfg = ObservabilityConfig::default();
    assert!(validate_feature_availability(&cfg).is_ok());
}

#[test]
fn validate_disabled_always_passes() {
    let mut cfg = ObservabilityConfig::default();
    cfg.promql.enabled = false;
    cfg.otlp.receiver.enabled = false;
    cfg.otlp.export.enabled = false;
    assert!(validate_feature_availability(&cfg).is_ok());
}

#[test]
fn toml_roundtrip() {
    let cfg = ObservabilityConfig::default();
    let toml_str = toml::to_string_pretty(&cfg).unwrap();
    let _parsed: ObservabilityConfig = toml::from_str(&toml_str).unwrap();
}

#[test]
fn unknown_fields_are_rejected() {
    assert!(toml::from_str::<ObservabilityConfig>("bogus = 1").is_err());
    assert!(toml::from_str::<PromqlConfig>("bogus = 1").is_err());
    assert!(toml::from_str::<OtlpConfig>("bogus = 1").is_err());
    assert!(toml::from_str::<OtlpReceiverConfig>("bogus = 1").is_err());
    assert!(toml::from_str::<OtlpExportConfig>("bogus = 1").is_err());
}
