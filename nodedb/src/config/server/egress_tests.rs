use super::*;

#[test]
fn an_absent_section_is_strict_and_a_bad_cidr_is_refused() {
    assert_eq!(
        EgressSettings::default().policy(),
        Ok(EgressPolicy::strict())
    );
    let bad = EgressSettings {
        allow_cidrs: vec!["10.0.0.0/99".into()],
        ..Default::default()
    };
    assert!(validate_egress(&bad).is_err());
    let toml =
        "allow_http = true\nallow_hosts = [\"localhost\"]\nallow_cidrs = [\"127.0.0.0/8\"]\n";
    let parsed: EgressSettings = toml::from_str(toml).expect("parses");
    assert!(parsed.policy().expect("valid").allow_http);
}
