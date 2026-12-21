use super::*;
use std::net::{Ipv4Addr, Ipv6Addr};

fn relaxed(hosts: &[&str], cidrs: &[&str], http: bool) -> EgressPolicy {
    let hosts: Vec<String> = hosts.iter().map(|h| (*h).to_string()).collect();
    let cidrs: Vec<String> = cidrs.iter().map(|c| (*c).to_string()).collect();
    EgressPolicy::from_parts(http, &hosts, &cidrs).expect("valid allow-list")
}

#[test]
fn a_log_line_shows_the_host_and_no_secret() {
    let host = url_host_for_log("https://user:pw@hooks.example.com/T00/s3cret?token=abc#frag");
    assert_eq!(host, "hooks.example.com");
    assert_eq!(url_host_for_log("not a url s3cret"), "<no host>");
}

#[test]
fn https_public_dns_passes_strict() {
    assert!(
        EgressPolicy::strict()
            .check_url("https://auth.example.com/.well-known/jwks.json")
            .is_ok()
    );
}

#[test]
fn http_is_refused_unless_the_host_is_allowlisted() {
    assert_eq!(
        EgressPolicy::strict().check_url("http://example.com/"),
        Err(EgressError::NonHttps)
    );
    let p = relaxed(&["mirror.internal"], &[], true);
    assert!(p.check_url("http://mirror.internal/a.tif").is_ok());
    assert_eq!(
        p.check_url("http://evil.example.com/"),
        Err(EgressError::NonHttps)
    );
    assert_eq!(
        p.check_url("ftp://mirror.internal/"),
        Err(EgressError::NonHttps)
    );
}

#[test]
fn ip_literals_are_always_refused() {
    let p = relaxed(&["ignored"], &["0.0.0.0/0", "::/0"], true);
    for u in [
        "https://127.0.0.1/",
        "https://169.254.169.254/latest/meta-data/",
        "https://[::1]/",
        "http://10.0.0.5/",
    ] {
        assert_eq!(p.check_url(u), Err(EgressError::IpLiteral), "{u}");
    }
}

#[test]
fn private_addresses_need_an_allowlisted_host_and_cidr() {
    let p = relaxed(&["mirror.internal"], &["10.42.0.0/16"], false);
    let ip = |a, b, c, d| IpAddr::V4(Ipv4Addr::new(a, b, c, d));
    assert!(
        p.check_resolved("mirror.internal", &[ip(10, 42, 1, 5)])
            .is_ok()
    );
    assert!(
        p.check_resolved("mirror.internal", &[ip(10, 43, 0, 1)])
            .is_err()
    );
    assert!(
        p.check_resolved("evil.example.com", &[ip(10, 42, 0, 1)])
            .is_err()
    );
    assert!(
        p.check_resolved("evil.example.com", &[ip(127, 0, 0, 1)])
            .is_err()
    );
    assert!(p.check_resolved("evil.example.com", &[]).is_err());
    let mixed = [ip(93, 184, 216, 34), ip(169, 254, 169, 254)];
    assert!(p.check_resolved("cdn.example.com", &mixed).is_err());
    let v6 = relaxed(&["v6.internal"], &["fd00::/8"], false);
    let ula = IpAddr::V6(Ipv6Addr::new(0xfd12, 0, 0, 0, 0, 0, 0, 1));
    let link = IpAddr::V6(Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1));
    assert!(v6.check_resolved("v6.internal", &[ula]).is_ok());
    assert!(v6.check_resolved("v6.internal", &[link]).is_err());
}

#[test]
fn a_bad_cidr_is_an_error_at_build_time() {
    assert_eq!(
        EgressPolicy::from_parts(false, &[], &["not-a-cidr".into()]),
        Err(EgressError::BadCidr("not-a-cidr".into()))
    );
}
