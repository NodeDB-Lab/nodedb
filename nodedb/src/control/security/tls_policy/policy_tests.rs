use super::*;

fn policy(enabled: bool, min: &str, reject_cleartext: bool) -> TlsPolicy {
    TlsPolicy::from_config(&TlsPolicyConfig {
        enabled,
        min_tls_version: min.into(),
        reject_cleartext,
    })
    .expect("valid configuration")
}

// ── Cleartext ──────────────────────────────────────────────────────────

#[test]
fn cleartext_is_refused_when_configured_and_allowed_when_not() {
    let rejecting = policy(true, "1.2", true);
    assert_eq!(
        rejecting.check_connection(TransportSecurity::Cleartext, false),
        Err(TlsRefusal::CleartextRejected)
    );

    let permitting = policy(true, "1.2", false);
    assert!(
        permitting
            .check_connection(TransportSecurity::Cleartext, false)
            .is_ok()
    );
}

/// The carve-out, pinned: a superuser passes the cleartext rejection.
#[test]
fn superuser_is_exempt_from_the_cleartext_rejection() {
    let rejecting = policy(true, "1.2", true);
    assert!(
        rejecting
            .check_connection(TransportSecurity::Cleartext, true)
            .is_ok()
    );
}

/// The other half of the carve-out, pinned: it stops at cleartext. A
/// superuser on a below-minimum TLS connection is still refused.
#[test]
fn superuser_is_not_exempt_from_the_minimum_version() {
    let strict = policy(true, "1.3", true);
    assert_eq!(
        strict.check_connection(TransportSecurity::Tls(TlsVersion::Tls1_2), true),
        Err(TlsRefusal::VersionBelowMinimum {
            negotiated: TlsVersion::Tls1_2,
            required: TlsVersion::Tls1_3,
        })
    );
}

// ── Minimum version ────────────────────────────────────────────────────

#[test]
fn tls_below_the_minimum_is_refused_and_at_or_above_is_allowed() {
    let strict = policy(true, "1.3", false);
    assert_eq!(
        strict.check_connection(TransportSecurity::Tls(TlsVersion::Tls1_2), false),
        Err(TlsRefusal::VersionBelowMinimum {
            negotiated: TlsVersion::Tls1_2,
            required: TlsVersion::Tls1_3,
        })
    );
    assert!(
        strict
            .check_connection(TransportSecurity::Tls(TlsVersion::Tls1_3), false)
            .is_ok()
    );

    let relaxed = policy(true, "1.2", false);
    assert!(
        relaxed
            .check_connection(TransportSecurity::Tls(TlsVersion::Tls1_2), false)
            .is_ok(),
        "a connection exactly at the minimum is allowed"
    );
    assert!(
        relaxed
            .check_connection(TransportSecurity::Tls(TlsVersion::Tls1_3), false)
            .is_ok()
    );
    assert_eq!(
        relaxed.check_connection(TransportSecurity::Tls(TlsVersion::Tls1_0), false),
        Err(TlsRefusal::VersionBelowMinimum {
            negotiated: TlsVersion::Tls1_0,
            required: TlsVersion::Tls1_2,
        })
    );
}

/// The version comparison is a real comparison, not the old
/// string-in-the-error-message placeholder: raising the minimum changes
/// the verdict for the very same connection.
#[test]
fn raising_the_minimum_changes_the_verdict_for_the_same_connection() {
    let connection = TransportSecurity::Tls(TlsVersion::Tls1_2);
    assert!(
        policy(true, "1.2", false)
            .check_connection(connection, false)
            .is_ok()
    );
    assert!(
        policy(true, "1.3", false)
            .check_connection(connection, false)
            .is_err()
    );
}

#[test]
fn unidentified_tls_fails_closed() {
    let enforcing = policy(true, "1.2", false);
    assert_eq!(
        enforcing.check_connection(TransportSecurity::TlsUnidentified, false),
        Err(TlsRefusal::UnidentifiedVersion)
    );
    assert_eq!(
        enforcing.check_connection(TransportSecurity::TlsUnidentified, true),
        Err(TlsRefusal::UnidentifiedVersion),
        "the superuser carve-out covers cleartext only"
    );
}

// ── Master switch and configuration ────────────────────────────────────

#[test]
fn a_disabled_policy_refuses_nothing() {
    let disabled = policy(false, "1.3", true);
    assert!(
        disabled
            .check_connection(TransportSecurity::Cleartext, false)
            .is_ok()
    );
    assert!(
        disabled
            .check_connection(TransportSecurity::Tls(TlsVersion::Tls1_0), false)
            .is_ok()
    );
    assert!(
        disabled
            .check_connection(TransportSecurity::TlsUnidentified, false)
            .is_ok()
    );
}

#[test]
fn the_default_policy_is_off() {
    let default = TlsPolicy::default();
    assert!(!default.is_enforcing());
    assert_eq!(
        default,
        TlsPolicy::from_config(&TlsPolicyConfig::default()).expect("default")
    );
    assert!(
        default
            .check_connection(TransportSecurity::Cleartext, false)
            .is_ok()
    );
}

#[test]
fn an_unparseable_minimum_is_rejected_at_load_not_defaulted() {
    let result = TlsPolicy::from_config(&TlsPolicyConfig {
        enabled: true,
        min_tls_version: "1.2.3".into(),
        reject_cleartext: false,
    });
    assert!(matches!(result, Err(crate::Error::Config { .. })));
}

/// A typo in a dormant section is still a startup failure — it must not
/// wait to surface until the day the operator flips `enabled`.
#[test]
fn an_unparseable_minimum_is_rejected_even_while_disabled() {
    let result = TlsPolicy::from_config(&TlsPolicyConfig {
        enabled: false,
        min_tls_version: "tls-one-point-two".into(),
        reject_cleartext: false,
    });
    assert!(matches!(result, Err(crate::Error::Config { .. })));
}

#[test]
fn configured_minimum_reaches_the_policy() {
    assert_eq!(policy(true, "1.3", false).min_version(), TlsVersion::Tls1_3);
    assert_eq!(policy(true, "1.0", false).min_version(), TlsVersion::Tls1_0);
}
