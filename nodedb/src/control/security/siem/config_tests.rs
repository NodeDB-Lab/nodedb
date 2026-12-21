use super::*;

#[test]
fn default_is_not_configured_and_omitted_keys_fall_back() {
    let cfg: SiemConfig = toml::from_str("").expect("empty table is valid");
    assert!(cfg.destinations.is_empty());
    assert!(cfg.webhook_url.is_empty());
    assert_eq!(cfg.buffer_size, default_buffer_size());
    assert_eq!(cfg.flush_interval_secs, default_flush_interval_secs());
    assert_eq!(cfg.max_backoff_secs, default_max_backoff_secs());
}

#[test]
fn toml_section_populates_every_knob() {
    let cfg: SiemConfig = toml::from_str(
        r#"
        destinations = ["webhook"]
        webhook_url = "https://siem.example/ingest"
        webhook_hmac_secret = "s3cret"
        buffer_size = 42
        webhook_timeout_secs = 3
        flush_interval_secs = 5
        max_backoff_secs = 60
        "#,
    )
    .expect("valid siem table");
    assert_eq!(cfg.destinations, vec!["webhook".to_string()]);
    assert_eq!(cfg.webhook_url, "https://siem.example/ingest");
    assert_eq!(cfg.buffer_size, 42);
    assert_eq!(cfg.webhook_timeout_secs, 3);
    assert_eq!(cfg.flush_interval_secs, 5);
    assert_eq!(cfg.max_backoff_secs, 60);
}
