use super::*;

#[test]
fn default_is_off_and_breaks_no_existing_deployment() {
    let config = TlsPolicyConfig::default();
    assert!(!config.enabled);
    assert!(!config.reject_cleartext);
    assert_eq!(config.min_tls_version, "1.2");
}

#[test]
fn an_omitted_section_body_still_deserializes_to_the_defaults() {
    let config: TlsPolicyConfig = toml::from_str("").expect("empty section is valid");
    assert_eq!(config, TlsPolicyConfig::default());
}

#[test]
fn operator_values_survive_deserialization() {
    let config: TlsPolicyConfig = toml::from_str(
        r#"
        enabled = true
        min_tls_version = "1.3"
        reject_cleartext = true
        "#,
    )
    .expect("valid section");

    assert!(config.enabled);
    assert_eq!(config.min_tls_version, "1.3");
    assert!(config.reject_cleartext);
}
