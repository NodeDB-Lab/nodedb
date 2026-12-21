use super::*;

#[test]
fn cleartext_is_not_encrypted_and_has_no_version() {
    assert!(!TransportSecurity::Cleartext.is_encrypted());
    assert_eq!(TransportSecurity::Cleartext.version(), None);
}

#[test]
fn tls_reports_its_negotiated_version() {
    let transport = TransportSecurity::Tls(TlsVersion::Tls1_3);
    assert!(transport.is_encrypted());
    assert_eq!(transport.version(), Some(TlsVersion::Tls1_3));
}

/// An unidentified TLS connection is still encrypted — it just cannot be
/// ranked, which is a refusal rather than a pass.
#[test]
fn unidentified_tls_is_encrypted_but_unrankable() {
    assert!(TransportSecurity::TlsUnidentified.is_encrypted());
    assert_eq!(TransportSecurity::TlsUnidentified.version(), None);
}
