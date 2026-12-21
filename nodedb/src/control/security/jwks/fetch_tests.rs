use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::*;

/// Serve `head` and then `body_chunks` as a chunked body on every
/// connection. Returns the port.
async fn serve(head: String, body_chunks: usize, chunk: usize) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let head = head.clone();
            tokio::spawn(async move {
                let mut request = [0u8; 4096];
                let _ = socket.read(&mut request).await;
                if socket.write_all(head.as_bytes()).await.is_err() {
                    return;
                }
                let data = vec![b' '; chunk];
                for _ in 0..body_chunks {
                    let frame = format!("{chunk:x}\r\n");
                    if socket.write_all(frame.as_bytes()).await.is_err()
                        || socket.write_all(&data).await.is_err()
                        || socket.write_all(b"\r\n").await.is_err()
                    {
                        return;
                    }
                }
                let _ = socket.write_all(b"0\r\n\r\n").await;
            });
        }
    });
    port
}

fn local_policy() -> EgressPolicy {
    EgressPolicy::from_parts(
        true,
        &["localhost".to_string()],
        &["127.0.0.0/8".to_string(), "::1/128".to_string()],
    )
    .expect("valid policy")
}

#[tokio::test]
async fn a_chunked_body_over_the_cap_is_refused() {
    let head = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n"
        .to_string();
    // 2 MiB in 64 KiB chunks, with no Content-Length to check up front.
    let port = serve(head, 32, 64 * 1024).await;
    let url = format!("http://localhost:{port}/jwks.json");
    let err = fetch_jwks(&url, &local_policy())
        .await
        .expect_err("over the cap");
    assert!(matches!(err, JwksFetchError::BodyTooLarge), "{err}");
}

#[tokio::test]
async fn a_redirect_loop_hits_the_redirect_limit() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let head = format!(
        "HTTP/1.1 302 Found\r\nLocation: http://localhost:{port}/again\r\n\
         Content-Length: 0\r\nConnection: close\r\n\r\n"
    );
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let head = head.clone();
            tokio::spawn(async move {
                let mut request = [0u8; 4096];
                let _ = socket.read(&mut request).await;
                let _ = socket.write_all(head.as_bytes()).await;
            });
        }
    });
    let url = format!("http://localhost:{port}/jwks.json");
    let err = fetch_jwks(&url, &local_policy())
        .await
        .expect_err("redirect loop");
    assert!(matches!(err, JwksFetchError::RedirectLimit), "{err}");
}

#[tokio::test]
async fn a_host_outside_the_allow_list_is_refused_at_resolve() {
    // https passes the URL check, and the strict policy refuses the
    // loopback address localhost resolves to before any connect.
    let url = "https://localhost:9/jwks.json";
    let err = fetch_jwks(url, &EgressPolicy::strict())
        .await
        .expect_err("loopback");
    assert!(
        matches!(
            err,
            JwksFetchError::UrlValidation(EgressError::PrivateAddress)
        ),
        "{err}"
    );
}
