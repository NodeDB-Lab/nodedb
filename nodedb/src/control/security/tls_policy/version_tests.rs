use super::*;

#[test]
fn ordering_is_protocol_order_not_lexical_order() {
    assert!(TlsVersion::Tls1_3 > TlsVersion::Tls1_2);
    assert!(TlsVersion::Tls1_2 > TlsVersion::Tls1_1);
    assert!(TlsVersion::Tls1_0 < TlsVersion::Tls1_2);
    // The trap the string form falls into: "1.10" sorts below "1.2".
    assert!("1.10" < "1.2");
}

#[test]
fn parses_the_operator_facing_spellings() {
    assert_eq!(TlsVersion::parse("1.2").expect("1.2"), TlsVersion::Tls1_2);
    assert_eq!(
        TlsVersion::parse("  1.3 ").expect("padded 1.3"),
        TlsVersion::Tls1_3
    );
    assert_eq!(
        TlsVersion::parse("TLSv1.3").expect("TLSv1.3"),
        TlsVersion::Tls1_3
    );
    assert_eq!(
        TlsVersion::parse("tls1.2").expect("tls1.2"),
        TlsVersion::Tls1_2
    );
}

#[test]
fn unparseable_versions_are_rejected_loudly() {
    for raw in ["", "1.4", "1", "tls", "1,2", "latest", "TLS1.10"] {
        assert!(
            matches!(TlsVersion::parse(raw), Err(crate::Error::Config { .. })),
            "'{raw}' must not parse as a TLS version"
        );
    }
}

#[test]
fn negotiated_versions_map_onto_the_ladder() {
    use tokio_rustls::rustls::ProtocolVersion;

    assert_eq!(
        TlsVersion::from_negotiated(ProtocolVersion::TLSv1_3),
        Some(TlsVersion::Tls1_3)
    );
    assert_eq!(
        TlsVersion::from_negotiated(ProtocolVersion::TLSv1_2),
        Some(TlsVersion::Tls1_2)
    );
    assert_eq!(TlsVersion::from_negotiated(ProtocolVersion::SSLv3), None);
    assert_eq!(
        TlsVersion::from_negotiated(ProtocolVersion::Unknown(0x9999)),
        None
    );
}

#[test]
fn label_round_trips_through_parse() {
    for version in [
        TlsVersion::Tls1_0,
        TlsVersion::Tls1_1,
        TlsVersion::Tls1_2,
        TlsVersion::Tls1_3,
    ] {
        assert_eq!(
            TlsVersion::parse(version.label()).expect("label parses"),
            version
        );
    }
}
