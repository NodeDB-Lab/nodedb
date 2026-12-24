// SPDX-License-Identifier: BUSL-1.1

//! A refused startup ends the connection, at the byte level.
//!
//! The client here keeps its socket open and sends on after the refusal, which
//! `tokio_postgres` never does.

use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use hmac::{Hmac, Mac};
use pgwire::api::auth::sasl::scram::gen_salted_password;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_postgres::SimpleQueryMessage;

use crate::harness::TestServer;
use crate::harness::raw_pgwire::{RawPgConn, error_sqlstate};

const PROTOCOL_V3: i32 = 196_608;
const READ_DEADLINE: Duration = Duration::from_secs(10);
const PROBE: &str = "refused_startup_probe";

fn tagged(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut message = vec![tag];
    message.extend_from_slice(&((4 + body.len()) as i32).to_be_bytes());
    message.extend_from_slice(body);
    message
}

fn startup(user: &str, database: &str) -> Vec<u8> {
    let params = format!("user\0{user}\0database\0{database}\0\0");
    let mut message = ((8 + params.len()) as i32).to_be_bytes().to_vec();
    message.extend_from_slice(&PROTOCOL_V3.to_be_bytes());
    message.extend_from_slice(params.as_bytes());
    message
}

async fn read_message(stream: &mut TcpStream) -> (u8, Vec<u8>) {
    tokio::time::timeout(READ_DEADLINE, async {
        let tag = stream.read_u8().await.expect("message tag");
        let len = stream.read_i32().await.expect("message length") as usize;
        let mut body = vec![0u8; len - 4];
        stream.read_exact(&mut body).await.expect("message body");
        (tag, body)
    })
    .await
    .expect("the server must answer")
}

/// Every backend message up to the EOF the server must send.
async fn read_to_eof(stream: &mut TcpStream) -> Vec<(u8, Vec<u8>)> {
    let mut bytes = Vec::new();
    tokio::time::timeout(READ_DEADLINE, stream.read_to_end(&mut bytes))
        .await
        .expect("the server must close the connection")
        .expect("read to EOF");
    let mut messages = Vec::new();
    let mut rest = bytes.as_slice();
    while let [tag, a, b, c, d, tail @ ..] = rest {
        let len = i32::from_be_bytes([*a, *b, *c, *d]) as usize - 4;
        messages.push((*tag, tail[..len].to_vec()));
        rest = &tail[len..];
    }
    messages
}

fn assert_refusal(messages: &[(u8, Vec<u8>)], sqlstate: &str) {
    let (tag, body) = messages.first().expect("a refusal before EOF");
    assert_eq!(*tag, b'E', "the refusal comes first: {messages:?}");
    assert_eq!(error_sqlstate(body).as_deref(), Some(sqlstate));
    assert_eq!(
        messages.len(),
        1,
        "nothing follows the refusal, not even ReadyForQuery: {messages:?}"
    );
}

fn insert_probe() -> Vec<u8> {
    let sql = format!("INSERT INTO {PROBE} (id) VALUES ('ran')\0");
    tagged(b'Q', sql.as_bytes())
}

/// Start a SCRAM-SHA-256 login of user `nodedb` with `password`. The caller
/// sends the returned client-final message, which carries the proof.
async fn scram_until_proof(
    server: &TestServer,
    database: &str,
    password: &str,
) -> (TcpStream, Vec<u8>) {
    let mut stream = TcpStream::connect(("127.0.0.1", server.pg_port))
        .await
        .expect("connect");
    stream
        .write_all(&startup("nodedb", database))
        .await
        .expect("send startup");
    assert_eq!(read_message(&mut stream).await.0, b'R', "SASL request");

    let first_bare = "n=,r=refusedclientnonce";
    let client_first = format!("n,,{first_bare}");
    let mut initial = b"SCRAM-SHA-256\0".to_vec();
    initial.extend_from_slice(&(client_first.len() as i32).to_be_bytes());
    initial.extend_from_slice(client_first.as_bytes());
    stream
        .write_all(&tagged(b'p', &initial))
        .await
        .expect("send client-first");

    let (tag, body) = read_message(&mut stream).await;
    assert_eq!(tag, b'R', "server-first");
    let server_first = String::from_utf8_lossy(&body[4..]).into_owned();
    let field = |name: &str| {
        server_first
            .split(',')
            .find_map(|field| field.strip_prefix(name))
            .expect("server-first field")
            .to_owned()
    };
    let salt = BASE64.decode(field("s=")).expect("salt");
    let iterations = field("i=").parse().expect("iteration count");
    let without_proof = format!("c=biws,r={}", field("r="));

    let client_key = hmac_sha256(
        &gen_salted_password(password, &salt, iterations),
        b"Client Key",
    );
    let signature = hmac_sha256(
        &Sha256::digest(&client_key),
        format!("{first_bare},{server_first},{without_proof}").as_bytes(),
    );
    let proof: Vec<u8> = client_key
        .iter()
        .zip(&signature)
        .map(|(key, sign)| key ^ sign)
        .collect();
    let client_final = format!("{without_proof},p={}", BASE64.encode(proof));
    (stream, tagged(b'p', client_final.as_bytes()))
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC takes any key length");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

/// Send the startup and an `INSERT` in one write, so the statement is already
/// at the server when it refuses.
async fn refused_insert(server: &TestServer, database: &str, sqlstate: &str) {
    let mut bytes = startup("nodedb", database);
    bytes.extend_from_slice(&insert_probe());
    let mut stream = TcpStream::connect(("127.0.0.1", server.pg_port))
        .await
        .expect("connect");
    stream.write_all(&bytes).await.expect("send");
    assert_refusal(&read_to_eof(&mut stream).await, sqlstate);
}

async fn create_probe(server: &TestServer) {
    server
        .exec(&format!(
            "CREATE COLLECTION {PROBE} (id TEXT PRIMARY KEY) WITH (engine='document_strict')"
        ))
        .await
        .expect("create probe collection");
}

/// The write side closes before a wrongly accepted statement finishes, so the
/// absence of its row is watched for a while.
async fn assert_probe_stays_empty(server: &TestServer) {
    for _ in 0..20 {
        let messages = server
            .client
            .simple_query(&format!("SELECT id FROM {PROBE}"))
            .await
            .expect("read probe collection");
        assert!(
            !messages
                .iter()
                .any(|m| matches!(m, SimpleQueryMessage::Row(_))),
            "a statement ran on a refused connection"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test]
async fn an_unknown_database_refusal_runs_no_statement() {
    let server = TestServer::start().await;
    create_probe(&server).await;

    refused_insert(&server, "no_such_database", "3D000").await;
    assert_probe_stays_empty(&server).await;
}

#[tokio::test]
async fn a_connection_cap_refusal_runs_no_statement() {
    let server = TestServer::start().await;
    create_probe(&server).await;
    server
        .exec("ALTER DATABASE default SET QUOTA (max_connections = 1)")
        .await
        .expect("set connection cap");
    let _holder = RawPgConn::connect(server.pg_port, "nodedb", "default").await;

    refused_insert(&server, "default", "53400").await;
    assert_probe_stays_empty(&server).await;
}

/// The proof is right and the database is not. The server still sends its last
/// SCRAM message before it refuses.
#[tokio::test]
async fn an_unknown_database_after_a_right_password_runs_no_statement() {
    let server = TestServer::start_password().await;
    create_probe(&server).await;

    let (mut stream, mut bytes) = scram_until_proof(&server, "no_such_database", "nodedb").await;
    bytes.extend_from_slice(&insert_probe());
    stream.write_all(&bytes).await.expect("send");

    let messages = read_to_eof(&mut stream).await;
    let (tag, body) = messages.first().expect("server-final");
    assert_eq!((*tag, &body[..4]), (b'R', &12i32.to_be_bytes()[..]));
    assert_refusal(&messages[1..], "3D000");
    assert_probe_stays_empty(&server).await;
}

#[tokio::test]
async fn a_wrong_password_closes_a_client_that_stays_open() {
    let server = TestServer::start_password().await;
    let (mut stream, client_final) = scram_until_proof(&server, "default", "wrong").await;
    stream
        .write_all(&client_final)
        .await
        .expect("send client-final");

    assert_refusal(&read_to_eof(&mut stream).await, "28P01");

    // EOF alone shows a shut write side. A socket the server dropped also
    // rejects further bytes. The header announces a message that never ends,
    // so a server that still reads has nothing to answer.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let mut rejected = stream.write_all(b"Q\x00\x01\x00\x00").await.is_err();
    for _ in 0..20 {
        if rejected {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        rejected = stream.write_all(b"a").await.is_err();
    }
    assert!(rejected, "the server still holds the refused socket");
}
