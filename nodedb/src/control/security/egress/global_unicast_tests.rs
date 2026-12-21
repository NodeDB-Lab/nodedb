use super::*;

fn global(s: &str) -> bool {
    is_global_unicast(&s.parse().expect("ip"))
}

#[test]
fn private_loopback_and_link_local_are_not_global() {
    for ip in [
        "127.0.0.1",
        "10.1.2.3",
        "172.16.0.1",
        "192.168.1.1",
        "169.254.169.254",
        "100.64.0.1",
        "::1",
        "::",
        "fe80::1",
        "fd00::1",
        "ff02::1",
        "2001:db8::1",
    ] {
        assert!(!global(ip), "{ip}");
    }
    assert!(global("93.184.216.34"));
    assert!(global("2606:2800:220:1:248:1893:25c8:1946"));
}

#[test]
fn ipv4_mapped_takes_the_ipv4_verdict() {
    assert!(!global("::ffff:127.0.0.1"));
    assert!(!global("::ffff:169.254.169.254"));
    assert!(global("::ffff:93.184.216.34"));
}

#[test]
fn ipv4_compatible_takes_the_ipv4_verdict() {
    assert!(!global("::127.0.0.1"));
    assert!(!global("::10.0.0.1"));
    assert!(global("::93.184.216.34"));
}

#[test]
fn nat64_well_known_takes_the_ipv4_verdict() {
    assert!(!global("64:ff9b::127.0.0.1"));
    assert!(!global("64:ff9b::a9fe:a9fe"));
    assert!(global("64:ff9b::93.184.216.34"));
}

#[test]
fn nat64_local_use_is_not_global() {
    assert!(!global("64:ff9b:1::5db8:d822"));
    assert!(!global("64:ff9b:1:ffff::1"));
}

#[test]
fn six_to_four_takes_the_ipv4_verdict() {
    // 2002:WWXX:YYZZ:: embeds WW.XX.YY.ZZ.
    assert!(!global("2002:7f00:1::1"));
    assert!(!global("2002:c0a8:101::"));
    assert!(global("2002:5db8:d822::1"));
}

#[test]
fn teredo_is_not_global() {
    assert!(!global("2001:0:4136:e378:8000:63bf:3fff:fdd2"));
    assert!(!global("2001::1"));
}

#[test]
fn site_local_is_not_global() {
    assert!(!global("fec0::1"));
    assert!(!global("feff::1"));
}

#[test]
fn discard_only_is_not_global() {
    assert!(!global("100::1"));
    assert!(!global("100::ffff:ffff:ffff:ffff"));
    assert!(global("100:0:0:1::1"));
}

#[test]
fn benchmarking_and_documentation_are_not_global() {
    assert!(!global("2001:2::1"));
    assert!(!global("3fff::1"));
    assert!(!global("3fff:fff::1"));
    assert!(global("2001:4860::8888"));
}
