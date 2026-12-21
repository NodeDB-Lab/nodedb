use super::*;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use nodedb_cluster::InMemoryTokenStore;

fn memory_store() -> Arc<InMemoryTokenStore> {
    Arc::new(InMemoryTokenStore::new())
}

fn issuer_material(
    ca: &nexar::transport::tls::ClusterCa,
    credentials: &nodedb_cluster::TlsCredentials,
    cluster_secret: [u8; 32],
) -> crate::control::cluster::tls::BootstrapIssuerMaterial {
    crate::control::cluster::tls::BootstrapIssuerMaterial {
        ca_cert: ca.cert_der(),
        ca_key_der: ca.key_pair_pkcs8_der(),
        node_cert: credentials.cert.clone(),
        node_key_der: credentials.key.secret_der().to_vec(),
        cluster_secret,
    }
}

fn mint_token(
    secret: &[u8; 32],
    for_node: u64,
    ttl_secs: u64,
    issuer_spki: [u8; 32],
    ca_der: &[u8],
) -> String {
    let expiry = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + ttl_secs;
    nodedb_cluster::issue_token(secret, for_node, expiry, issuer_spki, ca_der).unwrap()
}

#[tokio::test]
async fn end_to_end_fetch_creds_roundtrip() {
    // 1. Bootstrap a local CA on the "server" side.
    let (ca, creds) =
        nodedb_cluster::generate_node_credentials_multi_san(&["node-1", "nodedb"]).unwrap();
    let ca_cert = ca.cert_der();
    let issuer_spki = creds.spki_pin;
    let cluster_secret = [0x42u8; 32];
    let issuer = issuer_material(&ca, &creds, cluster_secret);

    // 2. Spawn the listener.
    let (tx, rx) = tokio::sync::watch::channel(false);
    let (local, join) = spawn_with_store(
        "127.0.0.1:0".parse().unwrap(),
        &issuer,
        memory_store(),
        EnrollmentPublication {
            transport: None,
            metadata_proposer: None,
        },
        rx,
    )
    .unwrap();

    // Give the listener a moment to start accepting.
    tokio::time::sleep(Duration::from_millis(30)).await;

    // 3. Mint a fresh token for node 7 and fetch creds.
    let token = mint_token(&cluster_secret, 7, 60, issuer_spki, ca_cert.as_ref());
    let resp =
        nodedb_cluster::bootstrap_listener::fetch_creds(local, &token, 7, Duration::from_secs(3))
            .await
            .unwrap();

    assert!(resp.ok);
    assert!(!resp.ca_cert_der.is_empty());
    assert!(!resp.node_cert_der.is_empty());
    assert!(!resp.node_key_der.is_empty());
    assert_eq!(resp.cluster_secret, cluster_secret.to_vec());
    // Delivered CA cert matches the server's.
    assert_eq!(resp.ca_cert_der, ca_cert.as_ref().to_vec());

    let recovered =
        nodedb_cluster::bootstrap_listener::fetch_creds(local, &token, 7, Duration::from_secs(3))
            .await
            .unwrap();
    assert_eq!(recovered.node_cert_der, resp.node_cert_der);
    assert_eq!(recovered.node_key_der, resp.node_key_der);

    // 4. Shutdown.
    tx.send(true).unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(1), join).await;
}

#[tokio::test]
async fn credential_response_consumes_token_before_delivery_ack() {
    let (ca, creds) =
        nodedb_cluster::generate_node_credentials_multi_san(&["node-1", "nodedb"]).unwrap();
    let cluster_secret = [0x43u8; 32];
    let ca_cert = ca.cert_der();
    let issuer_spki = creds.spki_pin;
    let store = memory_store();
    let handler = HostBootstrapHandler::new(
        Arc::new(ca),
        cluster_secret,
        issuer_spki,
        Arc::clone(&store),
        None,
        None,
    );
    let token = mint_token(&cluster_secret, 8, 60, issuer_spki, ca_cert.as_ref());
    let request = BootstrapCredsRequest {
        token_hex: token,
        node_id: 8,
    };
    let remote: SocketAddr = "127.0.0.1:34008".parse().unwrap();

    let delivered = handler.handle(request.clone(), remote).await;
    assert!(delivered.ok);
    let recovered = handler.handle(request, remote).await;
    assert!(recovered.ok);
    assert_eq!(recovered.node_cert_der, delivered.node_cert_der);
    assert_eq!(recovered.node_key_der, delivered.node_key_der);
}

#[tokio::test]
async fn rejects_bad_token() {
    let (ca, creds) = nodedb_cluster::generate_node_credentials_multi_san(&["nodedb"]).unwrap();
    let ca_cert = ca.cert_der();
    let issuer_spki = creds.spki_pin;
    let cluster_secret = [0x55u8; 32];
    let issuer = issuer_material(&ca, &creds, cluster_secret);

    let (tx, rx) = tokio::sync::watch::channel(false);
    let (local, join) = spawn_with_store(
        "127.0.0.1:0".parse().unwrap(),
        &issuer,
        memory_store(),
        EnrollmentPublication {
            transport: None,
            metadata_proposer: None,
        },
        rx,
    )
    .unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;

    // Wrong secret → invalid MAC.
    let bad_token = mint_token(&[0xAAu8; 32], 1, 60, issuer_spki, ca_cert.as_ref());
    let err = nodedb_cluster::bootstrap_listener::fetch_creds(
        local,
        &bad_token,
        1,
        Duration::from_secs(3),
    )
    .await
    .unwrap_err();
    let msg = format!("{err}");
    assert!(msg.contains("token"), "got: {msg}");

    tx.send(true).unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(1), join).await;
}

#[tokio::test]
async fn rejects_node_id_mismatch() {
    let (ca, creds) = nodedb_cluster::generate_node_credentials_multi_san(&["nodedb"]).unwrap();
    let ca_cert = ca.cert_der();
    let issuer_spki = creds.spki_pin;
    let cluster_secret = [0x99u8; 32];
    let issuer = issuer_material(&ca, &creds, cluster_secret);

    let (tx, rx) = tokio::sync::watch::channel(false);
    let (local, join) = spawn_with_store(
        "127.0.0.1:0".parse().unwrap(),
        &issuer,
        memory_store(),
        EnrollmentPublication {
            transport: None,
            metadata_proposer: None,
        },
        rx,
    )
    .unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;

    // Token for node 2, request claims node 3.
    let token = mint_token(&cluster_secret, 2, 60, issuer_spki, ca_cert.as_ref());
    let err =
        nodedb_cluster::bootstrap_listener::fetch_creds(local, &token, 3, Duration::from_secs(3))
            .await
            .unwrap_err();
    let msg = format!("{err}");
    assert!(msg.contains("node id mismatch"), "got: {msg}");

    tx.send(true).unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(1), join).await;
}
