use super::*;

#[test]
fn defaults_match_documented_values() {
    let s = ServerSection::default();
    assert_eq!(s.host, IpAddr::V4(Ipv4Addr::LOCALHOST));
    assert_eq!(
        s.memory_limit,
        super::super::memory_detect::default_memory_limit()
    );
    assert!(s.memory_limit >= super::super::memory_detect::MIN_MEMORY_LIMIT);
    assert!(s.data_plane_cores >= 1);
    assert_eq!(s.max_connections, 4096);
    assert_eq!(s.log_format, LogFormat::Text);
}

#[test]
fn memory_limit_string_form_parses() {
    let s: ServerSection = toml::from_str("memory_limit = \"4GiB\"\n").unwrap();
    assert_eq!(s.memory_limit, 4 * 1024 * 1024 * 1024);
}

#[test]
fn memory_limit_int_form_parses() {
    let s: ServerSection = toml::from_str("memory_limit = 2147483648\n").unwrap();
    assert_eq!(s.memory_limit, 2147483648);
}

#[test]
fn memory_limit_negative_rejected() {
    let result: Result<ServerSection, _> = toml::from_str("memory_limit = -1\n");
    assert!(result.is_err());
}

#[test]
fn unknown_field_rejected() {
    let result: Result<ServerSection, _> = toml::from_str("frobnicate = true\n");
    assert!(result.is_err());
}

#[test]
fn single_node_calvin_key_rejected() {
    let result: Result<ServerSection, _> = toml::from_str("single_node_calvin = false\n");
    assert!(result.is_err());
}
