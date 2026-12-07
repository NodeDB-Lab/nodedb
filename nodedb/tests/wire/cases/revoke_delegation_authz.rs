// SPDX-License-Identifier: BUSL-1.1

//! Wire tests for `DELEGATE AUTH USER` and `REVOKE DELEGATION` authorization:
//! only the delegator (non-OIDC local `user_id` match) or a superuser may
//! create or revoke a delegation.

use nodedb_test_support::jwks_fixture::{JwksFixture, now_secs};
use nodedb_test_support::native_harness::{do_handshake, send_request, send_sql};
use nodedb_types::protocol::opcodes::ResponseStatus;
use nodedb_types::protocol::text_fields::TextFields;
use nodedb_types::protocol::{AuthMethod, HelloFrame, OpCode};

use crate::harness::TestServer;

const ISSUER: &str = "https://delegation-authz.example/";
const AUDIENCE: &str = "nodedb-delegation";

fn test_credential(label: &str) -> String {
    format!("{label}-{}-k9", std::process::id())
}

async fn err_sqlstate(client: &tokio_postgres::Client, sql: &str) -> String {
    let Err(err) = client.simple_query(sql).await else {
        panic!("expected SQL error for: {sql}");
    };
    err.as_db_error()
        .map(|db| db.code().code().to_string())
        .unwrap_or_else(|| panic!("expected DbError SQLSTATE for '{sql}', got: {err:?}"))
}

async fn session_user_id(client: &tokio_postgres::Client) -> String {
    let msgs = client.simple_query("SHOW SESSION").await.unwrap();
    for msg in msgs {
        if let tokio_postgres::SimpleQueryMessage::Row(row) = msg
            && let Some(uid) = row.get("user_id")
        {
            return uid.to_string();
        }
    }
    panic!("SHOW SESSION returned no user_id column");
}

async fn delegation_count(client: &tokio_postgres::Client) -> usize {
    let msgs = client.simple_query("SHOW DELEGATIONS").await.unwrap();
    msgs.iter()
        .filter(|m| matches!(m, tokio_postgres::SimpleQueryMessage::Row(_)))
        .count()
}

async fn native_oidc_auth(server: &TestServer, token: &str) -> tokio::net::TcpStream {
    let addr = std::net::SocketAddr::new(std::net::Ipv4Addr::LOCALHOST.into(), server.native_port);
    let (mut stream, _ack) = do_handshake(addr, &HelloFrame::current())
        .await
        .expect("native handshake");
    let auth = send_request(
        &mut stream,
        1,
        OpCode::Auth,
        TextFields {
            auth: Some(AuthMethod::OidcBearer {
                token: token.to_string(),
                provider: None,
            }),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(auth.status, ResponseStatus::Ok, "oidc auth: {auth:?}");
    stream
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_delegator_or_superuser_can_revoke_and_oidc_bearer_cannot_masquerade() {
    let fixture = JwksFixture::spawn().await;
    let server = TestServer::start().await;

    let alice_cred = test_credential("dlg_alice");
    let bob_cred = test_credential("dlg_bob");
    let charlie_cred = test_credential("dlg_charlie");
    let admin_cred = test_credential("dlg_admin");

    server.exec("CREATE TENANT dlg_t2 ID 2").await.unwrap();
    server
        .exec(&format!(
            "CREATE USER dlg_alice WITH PASSWORD '{alice_cred}' ROLE readwrite TENANT 2"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "CREATE USER dlg_bob WITH PASSWORD '{bob_cred}' ROLE readwrite TENANT 2"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "CREATE USER dlg_charlie WITH PASSWORD '{charlie_cred}' ROLE readwrite TENANT 2"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "CREATE USER dlg_admin WITH PASSWORD '{admin_cred}' ROLE tenant_admin TENANT 2"
        ))
        .await
        .unwrap();

    let (alice, h_alice) = server.connect_as("dlg_alice", &alice_cred).await.unwrap();
    let (bob, h_bob) = server.connect_as("dlg_bob", &bob_cred).await.unwrap();
    let (charlie, h_charlie) = server
        .connect_as("dlg_charlie", &charlie_cred)
        .await
        .unwrap();
    let (admin, h_admin) = server.connect_as("dlg_admin", &admin_cred).await.unwrap();

    let alice_id = session_user_id(&alice).await;
    let bob_id = session_user_id(&bob).await;
    let charlie_id = session_user_id(&charlie).await;

    alice
        .simple_query(&format!(
            "DELEGATE AUTH USER '{bob_id}' AS AUTH USER '{alice_id}' SCOPES 'profile:read' REASON 'cover'"
        ))
        .await
        .unwrap();
    assert_eq!(delegation_count(&alice).await, 1);

    let revoke_sql = format!("REVOKE DELEGATION FROM '{bob_id}' AS '{alice_id}'");
    assert_eq!(err_sqlstate(&bob, &revoke_sql).await, "42501");
    assert_eq!(err_sqlstate(&charlie, &revoke_sql).await, "42501");
    assert_eq!(err_sqlstate(&admin, &revoke_sql).await, "42501");
    assert_eq!(delegation_count(&alice).await, 1);

    // OidcBearer claiming Alice's numeric `user_id` must be blocked from both
    // creating and revoking delegations on her behalf.
    server
        .exec(&format!(
            "CREATE OIDC PROVIDER dlg_idp \
             ISSUER '{ISSUER}' \
             JWKS_URI '{}' \
             AUDIENCE '{AUDIENCE}' \
             TENANT 2 \
             CLAIM MAPPING WHEN sub = '*' SET DEFAULT_DATABASE = 0",
            fixture.jwks_url()
        ))
        .await
        .unwrap();

    let alice_uid: u64 = alice_id.parse().expect("numeric alice user_id");
    let now = now_secs();
    let token = fixture.mint(&serde_json::json!({
        "iss": ISSUER,
        "aud": AUDIENCE,
        "sub": "oidc_impostor",
        "user_id": alice_uid,
        "iat": now,
        "exp": now + 600,
    }));
    let mut oidc_stream = native_oidc_auth(&server, &token).await;

    let forged_delegate = format!(
        "DELEGATE AUTH USER '{charlie_id}' AS AUTH USER '{alice_id}' SCOPES 'profile:read' REASON 'forged'"
    );
    let delegate_resp = send_sql(&mut oidc_stream, 2, &forged_delegate).await;
    assert_eq!(
        delegate_resp.error.as_ref().map(|e| e.code.as_str()),
        Some("42501"),
        "{delegate_resp:?}"
    );

    let revoke_resp = send_sql(&mut oidc_stream, 3, &revoke_sql).await;
    assert_eq!(
        revoke_resp.error.as_ref().map(|e| e.code.as_str()),
        Some("42501"),
        "{revoke_resp:?}"
    );
    assert_eq!(delegation_count(&alice).await, 1);

    // Delegator revokes their own delegation.
    alice.simple_query(&revoke_sql).await.unwrap();
    assert_eq!(delegation_count(&alice).await, 0);

    // Re-create and verify superuser can revoke across tenant/owner boundary.
    alice
        .simple_query(&format!(
            "DELEGATE AUTH USER '{bob_id}' AS AUTH USER '{alice_id}' SCOPES 'profile:read' REASON 'cover2'"
        ))
        .await
        .unwrap();
    assert_eq!(delegation_count(&alice).await, 1);
    server.exec(&revoke_sql).await.unwrap();
    assert_eq!(delegation_count(&alice).await, 0);

    drop(alice);
    drop(bob);
    drop(charlie);
    drop(admin);
    h_alice.abort();
    h_bob.abort();
    h_charlie.abort();
    h_admin.abort();
}
