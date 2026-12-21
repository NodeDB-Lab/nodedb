use std::net::SocketAddr;

use super::*;

#[test]
fn a_request_field_defaults_to_strong_and_refuses_an_unknown_level() {
    assert_eq!(parse_request_field(None).unwrap(), ReadConsistency::Strong);
    assert_eq!(
        parse_request_field(Some("eventual")).unwrap(),
        ReadConsistency::Eventual
    );
    assert!(matches!(
        parse_request_field(Some("sometimes")),
        Err(crate::Error::BadRequest { detail }) if detail.contains("sometimes")
    ));
}

#[test]
fn parse_strong() {
    assert_eq!(parse_value("strong"), Some(ReadConsistency::Strong));
    assert_eq!(parse_value("STRONG"), Some(ReadConsistency::Strong));
}

#[test]
fn parse_eventual() {
    assert_eq!(parse_value("eventual"), Some(ReadConsistency::Eventual));
}

#[test]
fn parse_bounded_staleness_seconds() {
    let rc = parse_value("bounded_staleness:5").unwrap();
    assert_eq!(
        rc,
        ReadConsistency::BoundedStaleness(Duration::from_secs(5))
    );
}

#[test]
fn parse_bounded_staleness_with_s_suffix() {
    let rc = parse_value("bounded_staleness:5s").unwrap();
    assert_eq!(
        rc,
        ReadConsistency::BoundedStaleness(Duration::from_secs(5))
    );
}

#[test]
fn parse_bounded_staleness_fractional() {
    let rc = parse_value("bounded_staleness:0.5s").unwrap();
    assert_eq!(
        rc,
        ReadConsistency::BoundedStaleness(Duration::from_millis(500))
    );
}

#[test]
fn parse_rejects_zero_staleness() {
    assert!(parse_value("bounded_staleness:0").is_none());
}

#[test]
fn parse_rejects_non_finite_negative_and_overflow_staleness() {
    for raw in [
        "bounded_staleness:NaN",
        "bounded_staleness:nan",
        "bounded_staleness:inf",
        "bounded_staleness:+inf",
        "bounded_staleness:-inf",
        "bounded_staleness:-1.0",
        "bounded_staleness:1e300",
        "bounded_staleness:1e300s",
    ] {
        assert!(parse_value(raw).is_none(), "expected None for {raw}");
        assert!(
            matches!(
                parse_request_field(Some(raw)),
                Err(crate::Error::BadRequest { .. })
            ),
            "expected BadRequest for {raw}"
        );
    }
}

#[test]
fn parse_rejects_garbage() {
    assert!(parse_value("foobar").is_none());
    assert!(parse_value("").is_none());
}

#[test]
fn format_roundtrip_strong() {
    let s = format_value(&ReadConsistency::Strong);
    assert_eq!(parse_value(&s), Some(ReadConsistency::Strong));
}

#[test]
fn format_roundtrip_bounded() {
    let rc = ReadConsistency::BoundedStaleness(Duration::from_secs(10));
    let s = format_value(&rc);
    assert_eq!(parse_value(&s), Some(rc));
}

#[test]
fn format_roundtrip_eventual() {
    let s = format_value(&ReadConsistency::Eventual);
    assert_eq!(parse_value(&s), Some(ReadConsistency::Eventual));
}

#[test]
fn session_store_defaults_to_strong() {
    let store = SessionStore::new();
    let addr: SocketAddr = "127.0.0.1:5432".parse().unwrap();
    store.ensure_session(addr);
    assert_eq!(store.read_consistency(addr), ReadConsistency::Strong);
}

#[test]
fn session_store_reads_set_value() {
    let store = SessionStore::new();
    let addr: SocketAddr = "127.0.0.1:5432".parse().unwrap();
    store.ensure_session(addr);
    store.set_parameter(addr, PARAM_KEY.to_string(), "eventual".to_string());
    assert_eq!(store.read_consistency(addr), ReadConsistency::Eventual);
}
