use std::time::Duration;

use super::*;

fn loopback_any_port() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 0))
}

/// A reserved socket refuses connections at once, so a client connecting
/// during boot never waits in the kernel's accept queue.
#[tokio::test]
async fn a_reserved_socket_refuses_connections_until_it_listens() {
    let reserved = ReservedSocket::bind(loopback_any_port()).expect("bind");
    let addr = reserved.local_addr();
    assert_ne!(addr.port(), 0);

    let refused =
        tokio::time::timeout(Duration::from_secs(5), tokio::net::TcpStream::connect(addr))
            .await
            .expect("a refusal is immediate");
    assert!(
        refused.is_err(),
        "a reserved socket must refuse connections"
    );

    let listener = reserved.listen().expect("listen");
    let (connected, accepted) =
        tokio::join!(tokio::net::TcpStream::connect(addr), listener.accept());
    connected.expect("connect after listen");
    accepted.expect("accept after listen");
}

/// An address another socket listens on cannot be reserved.
#[tokio::test]
async fn an_address_in_use_cannot_be_reserved() {
    let occupied = TcpListener::bind(loopback_any_port())
        .await
        .expect("occupy a port");
    let addr = occupied.local_addr().expect("occupied addr");
    assert!(ReservedSocket::bind(addr).is_err());
}
