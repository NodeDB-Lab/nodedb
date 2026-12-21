use super::*;

#[test]
fn strips_the_port_from_a_socket_address() {
    assert_eq!(
        client_ip_from_peer("10.1.2.3:5432").as_deref(),
        Some("10.1.2.3")
    );
    assert_eq!(client_ip_from_peer("[::1]:5432").as_deref(), Some("::1"));
}

#[test]
fn accepts_a_bare_address() {
    assert_eq!(
        client_ip_from_peer("192.0.2.7").as_deref(),
        Some("192.0.2.7")
    );
}

/// A transport label, an empty string, or a socket path is not a remote
/// address and must never be scored as if it were an IP.
#[test]
fn rejects_a_non_address_placeholder() {
    assert_eq!(client_ip_from_peer("http"), None);
    assert_eq!(client_ip_from_peer(""), None);
    assert_eq!(client_ip_from_peer("unix:/tmp/nodedb.sock"), None);
}
