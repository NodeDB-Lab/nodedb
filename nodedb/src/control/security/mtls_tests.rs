use super::*;

#[test]
fn tls_config_defaults() {
    let cfg = TlsConfig::default();
    assert_eq!(cfg.min_tls_version, TlsVersion::Tls13);
    assert!(cfg.require_client_cert);
    assert_eq!(cfg.cert_reload_interval_secs, 3600);
}

#[test]
fn cert_validation_states() {
    let valid = CertValidation::Valid(PeerIdentity {
        common_name: "node-1.nodedb.local".into(),
        san_dns: vec!["node-1.nodedb.local".into()],
        is_node: true,
    });
    assert!(valid.is_valid());
    assert_eq!(valid.identity().unwrap().common_name, "node-1.nodedb.local");

    let expired = CertValidation::Expired {
        cn: "node-2".into(),
        expired_at: "2024-01-01".into(),
    };
    assert!(!expired.is_valid());
    assert!(expired.identity().is_none());

    assert!(!CertValidation::UntrustedCa.is_valid());
    assert!(!CertValidation::NoCertificate.is_valid());
}

#[test]
fn cert_rotation_lifecycle() {
    let mut state = CertRotationState::new("SERIAL-001".into());
    assert_eq!(state.rotations, 0);
    assert!(state.last_error.is_none());

    state.rotated("SERIAL-002".into());
    assert_eq!(state.rotations, 1);
    assert_eq!(state.serial, "SERIAL-002");

    state.rotation_failed("file not found".into());
    assert_eq!(state.last_error.as_deref(), Some("file not found"));

    state.rotated("SERIAL-003".into());
    assert_eq!(state.rotations, 2);
    assert!(state.last_error.is_none());
}

#[test]
fn peer_identity_node_vs_client() {
    let node = PeerIdentity {
        common_name: "node-1".into(),
        san_dns: vec![],
        is_node: true,
    };
    assert!(node.is_node);

    let client = PeerIdentity {
        common_name: "app-client".into(),
        san_dns: vec![],
        is_node: false,
    };
    assert!(!client.is_node);
}
