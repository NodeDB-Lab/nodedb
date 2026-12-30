use super::*;

#[test]
fn bootstrap_listener_uses_a_distinct_deterministic_port() {
    let transport = "127.0.0.1:9400".parse().unwrap();
    assert_eq!(
        bootstrap_listener_addr(transport).unwrap(),
        "127.0.0.1:9402".parse::<std::net::SocketAddr>().unwrap()
    );
    assert!(
        bootstrap_listener_addr("127.0.0.1:65534".parse::<std::net::SocketAddr>().unwrap())
            .is_err()
    );
    assert!(
        bootstrap_listener_addr("127.0.0.1:65535".parse::<std::net::SocketAddr>().unwrap())
            .is_err()
    );
}
