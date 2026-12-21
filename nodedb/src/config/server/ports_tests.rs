use super::*;

#[test]
fn defaults_match_documented_values() {
    let p = PortsConfig::default();
    assert_eq!(p.native, 6433);
    assert_eq!(p.pgwire, 6432);
    assert_eq!(p.http, 6480);
    assert_eq!(p.sync, 9090);
    assert!(p.resp.is_none());
    assert!(p.ilp.is_none());
}

#[test]
fn unknown_port_field_rejected() {
    let raw = "native = 1234\nhonk = 9999\n";
    let result: Result<PortsConfig, _> = toml::from_str(raw);
    assert!(result.is_err());
}
