use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::*;
use crate::control::security::egress::resolver::tests::table;

fn client(policy: EgressPolicy, max_redirects: usize) -> reqwest::Client {
    egress_client(
        Arc::new(policy),
        table(&[("mirror.test", "127.0.0.1"), ("rebind.test", "127.0.0.1")]),
        EgressClientOptions {
            timeout: Some(Duration::from_secs(5)),
            connect_timeout: Duration::from_secs(5),
            read_timeout: Duration::from_secs(5),
            max_redirects,
        },
    )
    .expect("client")
}

fn mirror_policy() -> EgressPolicy {
    EgressPolicy::from_parts(true, &["mirror.test".into()], &["127.0.0.0/8".into()])
        .expect("valid policy")
}

/// A loopback server that answers every request with a redirect to
/// itself. Returns its port.
async fn redirect_loop() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut request = [0u8; 2048];
                let _ = socket.read(&mut request).await;
                let answer = format!(
                    "HTTP/1.1 302 Found\r\nLocation: http://mirror.test:{port}/next\r\n\
                     Content-Length: 0\r\nConnection: close\r\n\r\n"
                );
                let _ = socket.write_all(answer.as_bytes()).await;
            });
        }
    });
    port
}

#[tokio::test]
async fn each_fault_is_classified() {
    let port = redirect_loop().await;
    let err = client(mirror_policy(), 0)
        .get(format!("http://mirror.test:{port}/a"))
        .send()
        .await
        .expect_err("redirect cap");
    assert_eq!(classify(&err), EgressFault::TooManyRedirects(0));

    let err = client(mirror_policy(), 3)
        .get(format!("http://rebind.test:{port}/a"))
        .send()
        .await
        .expect_err("loopback refused");
    assert_eq!(
        classify(&err),
        EgressFault::Refused(EgressError::PrivateAddress)
    );

    // An allowed host with nothing listening fails at connect.
    let closed = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let closed_port = closed.local_addr().expect("addr").port();
    drop(closed);
    let err = client(mirror_policy(), 3)
        .get(format!("http://mirror.test:{closed_port}/a"))
        .send()
        .await
        .expect_err("connection refused");
    assert_eq!(classify(&err), EgressFault::Other);
}
