// SPDX-License-Identifier: BUSL-1.1

//! Wire tests verifying API key binding by `user_id` across `DROP USER` /
//! `CREATE USER` with the same username, plus exclusion of `OidcBearer`
//! sessions from own-account `ALTER USER` and `API KEY` operations.

use nodedb_test_support::jwks_fixture::{JwksFixture, now_secs};
use nodedb_test_support::native_harness::{
    do_handshake, send_api_key_auth, send_request, send_sql,
};
use nodedb_types::protocol::opcodes::ResponseStatus;
use nodedb_types::protocol::text_fields::TextFields;
use nodedb_types::protocol::{AuthMethod, HelloFrame, NativeResponse, OpCode};

use crate::harness::TestServer;

const ISSUER: &str = "https://apikey-oidc-collision.example/";
const AUDIENCE: &str = "nodedb-apikey-oidc";

fn test_credential(label: &str) -> String {
    format!("{label}-{}-k9", std::process::id())
}

async fn native_api_key_auth(server: &TestServer, token: &str) -> NativeResponse {
    let addr = std::net::SocketAddr::new(std::net::Ipv4Addr::LOCALHOST.into(), server.native_port);
    let (mut stream, _ack) = do_handshake(addr, &HelloFrame::current())
        .await
        .expect("native handshake");
    send_api_key_auth(&mut stream, 1, token.to_string()).await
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

async fn http_bearer_query_status(server: &TestServer, token: &str, sql: &str) -> u16 {
    reqwest::Client::new()
        .post(format!("http://127.0.0.1:{}/v1/query", server.http_port))
        .bearer_auth(token)
        .json(&serde_json::json!({ "sql": sql }))
        .send()
        .await
        .expect("POST /v1/query")
        .status()
        .as_u16()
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropped_and_recreated_user_cannot_use_or_own_prior_api_key() {
    let server = TestServer::start().await;
    let cred1 = test_credential("ak_first");
    let cred2 = test_credential("ak_second");

    server.exec("CREATE TENANT ak_t2 ID 2").await.unwrap();
    server
        .exec(&format!(
            "CREATE USER ak_alice WITH PASSWORD '{cred1}' ROLE readwrite TENANT 2"
        ))
        .await
        .unwrap();

    // First incarnation creates an API key and proves it authenticates.
    let (alice1, h1) = server.connect_as("ak_alice", &cred1).await.unwrap();
    let msgs = alice1
        .simple_query("CREATE API KEY FOR ak_alice")
        .await
        .unwrap();
    let old_token = msgs
        .iter()
        .find_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(row) => row.get("api_key").map(str::to_string),
            _ => None,
        })
        .expect("api_key token");

    let list_msgs = alice1.simple_query("LIST API KEYS").await.unwrap();
    let old_key_id = list_msgs
        .iter()
        .find_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(row) => row.get("key_id").map(str::to_string),
            _ => None,
        })
        .expect("old key_id");
    drop(alice1);
    h1.abort();

    assert_eq!(
        native_api_key_auth(&server, &old_token).await.status,
        ResponseStatus::Ok
    );
    assert_eq!(
        http_bearer_query_status(&server, &old_token, "SHOW SESSION").await,
        200
    );

    // Drop and recreate with the exact same username and tenant.
    server.exec("DROP USER ak_alice").await.unwrap();
    assert_ne!(
        native_api_key_auth(&server, &old_token).await.status,
        ResponseStatus::Ok
    );
    assert_eq!(
        http_bearer_query_status(&server, &old_token, "SHOW SESSION").await,
        401
    );

    server
        .exec(&format!(
            "CREATE USER ak_alice WITH PASSWORD '{cred2}' ROLE readwrite TENANT 2"
        ))
        .await
        .unwrap();

    // Old token remains rejected on native and HTTP after username reuse.
    assert_ne!(
        native_api_key_auth(&server, &old_token).await.status,
        ResponseStatus::Ok
    );
    assert_eq!(
        http_bearer_query_status(&server, &old_token, "SHOW SESSION").await,
        401
    );

    // New incarnation does not see or own the prior incarnation's key.
    let (alice2, h2) = server.connect_as("ak_alice", &cred2).await.unwrap();
    let new_list = alice2.simple_query("LIST API KEYS").await.unwrap();
    let listed_ids: Vec<String> = new_list
        .iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(row) => row.get("key_id").map(str::to_string),
            _ => None,
        })
        .collect();
    assert!(
        !listed_ids.contains(&old_key_id),
        "new account must not inherit prior key_id: {listed_ids:?}"
    );

    let revoke_err = alice2
        .simple_query(&format!("REVOKE API KEY {old_key_id}"))
        .await
        .expect_err("new account must not own old key");
    assert_eq!(
        revoke_err.as_db_error().map(|db| db.code().code()),
        Some("42501")
    );

    drop(alice2);
    h2.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oidc_bearer_with_matching_user_id_is_not_own_local_account() {
    let fixture = JwksFixture::spawn().await;
    let server = TestServer::start().await;
    let local_cred = test_credential("oidc_local");

    server.exec("CREATE TENANT oidc_ak_t2 ID 2").await.unwrap();
    server
        .exec(&format!(
            "CREATE USER collide_user WITH PASSWORD '{local_cred}' ROLE readwrite TENANT 2"
        ))
        .await
        .unwrap();

    let (local_client, h_local) = server
        .connect_as("collide_user", &local_cred)
        .await
        .unwrap();
    let uid: u64 = session_user_id(&local_client)
        .await
        .parse()
        .expect("numeric user_id");
    local_client
        .simple_query("CREATE API KEY FOR collide_user")
        .await
        .unwrap();
    let key_msgs = local_client.simple_query("LIST API KEYS").await.unwrap();
    let key_id = key_msgs
        .iter()
        .find_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(row) => row.get("key_id").map(str::to_string),
            _ => None,
        })
        .expect("collide_user key_id");
    drop(local_client);
    h_local.abort();

    server
        .exec(&format!(
            "CREATE OIDC PROVIDER collide_idp \
             ISSUER '{ISSUER}' \
             JWKS_URI '{}' \
             AUDIENCE '{AUDIENCE}' \
             TENANT 2 \
             CLAIM MAPPING WHEN sub = '*' SET DEFAULT_DATABASE = 0",
            fixture.jwks_url()
        ))
        .await
        .unwrap();

    let now = now_secs();
    let jwt = fixture.mint(&serde_json::json!({
        "iss": ISSUER,
        "aud": AUDIENCE,
        "sub": "collide_user",
        "user_id": uid,
        "iat": now,
        "exp": now + 600,
    }));
    let mut stream = native_oidc_auth(&server, &jwt).await;

    let replacement_cred = test_credential("oidc_replace");
    for (seq, sql) in [
        (
            2,
            format!("ALTER USER collide_user SET PASSWORD '{replacement_cred}'"),
        ),
        (
            3,
            "ALTER USER collide_user SET DEFAULT DATABASE default".to_string(),
        ),
        (4, "CREATE API KEY FOR collide_user".to_string()),
        (5, "LIST API KEYS FOR collide_user".to_string()),
        (6, format!("REVOKE API KEY {key_id}")),
    ] {
        let resp = send_sql(&mut stream, seq, &sql).await;
        let err = resp
            .error
            .unwrap_or_else(|| panic!("OIDC bearer must be refused for '{sql}'"));
        assert_eq!(err.code, "42501", "{sql}: {err:?}");
    }

    let list_resp = send_sql(&mut stream, 7, "LIST API KEYS").await;
    assert_eq!(list_resp.status, ResponseStatus::Ok, "{list_resp:?}");
    assert!(
        list_resp.rows.unwrap_or_default().is_empty(),
        "OIDC bearer must not see local user API keys"
    );
}
