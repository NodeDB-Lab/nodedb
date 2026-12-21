use super::*;
use crate::control::security::tls_policy::TlsVersion;

fn parts_with(transport: Option<TransportSecurity>) -> Parts {
    let (mut parts, _) = axum::http::Request::new(()).into_parts();
    if let Some(transport) = transport {
        parts.extensions.insert(transport);
    }
    parts
}

#[test]
fn reads_the_injected_transport() {
    let parts = parts_with(Some(TransportSecurity::Tls(TlsVersion::Tls1_3)));
    assert_eq!(
        transport_from_parts(&parts).expect("injected"),
        TransportSecurity::Tls(TlsVersion::Tls1_3)
    );

    let parts = parts_with(Some(TransportSecurity::Cleartext));
    assert_eq!(
        transport_from_parts(&parts).expect("injected"),
        TransportSecurity::Cleartext
    );
}

#[test]
fn a_missing_injection_fails_closed() {
    let parts = parts_with(None);
    assert!(
        matches!(transport_from_parts(&parts), Err(ApiError::Internal(_))),
        "a request whose transport is unknown must not be admitted"
    );
}
