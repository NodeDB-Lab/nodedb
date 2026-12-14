// SPDX-License-Identifier: BUSL-1.1

//! A native direct write the caller may not perform binds no surrogate.
//!
//! The collection's grants are decided before the plan builder binds any key
//! to a surrogate, so a refused write leaves the binding table unchanged.

use nodedb::control::security::apikey::CreateKeyParams;
use nodedb::control::security::identity::Role;
use nodedb::control::state::SharedState;
use nodedb::types::{DatabaseId, TenantId};
use nodedb_test_support::native_harness::{
    NativeTestServer, do_handshake, send_api_key_auth, send_request, send_sql,
};
use nodedb_types::CollectionKey;
use nodedb_types::protocol::opcodes::ResponseStatus;
use nodedb_types::protocol::text_fields::TextFields;
use nodedb_types::protocol::{HelloFrame, OpCode};

const TENANT: TenantId = TenantId::new(1);

fn create_api_key(shared: &SharedState, username: &str, roles: Vec<Role>) -> String {
    let id = shared
        .credentials
        .create_service_account(username, TENANT, roles, vec![DatabaseId::DEFAULT])
        .expect("create native service account");
    shared
        .api_keys
        .create_key(
            CreateKeyParams {
                username,
                user_id: id,
                tenant_id: TENANT,
                expires_secs: 0,
                scope: vec![],
                accessible_databases: vec![DatabaseId::DEFAULT],
            },
            Some(shared.credentials.catalog()),
        )
        .expect("create native API key")
}

async fn authenticated_stream(server: &NativeTestServer, token: String) -> tokio::net::TcpStream {
    let (mut stream, _) = do_handshake(server.addr, &HelloFrame::current())
        .await
        .expect("native handshake");
    let auth = send_api_key_auth(&mut stream, 1, token).await;
    assert_eq!(auth.status, ResponseStatus::Ok, "native API key auth");
    stream
}

fn bound(server: &NativeTestServer, collection: &str, key: &str) -> bool {
    server
        .shared
        .surrogate_assigner
        .lookup_bound(
            CollectionKey::from_bare(DatabaseId::DEFAULT, collection),
            TENANT,
            key.as_bytes(),
        )
        .expect("surrogate lookup")
        .is_some()
}

/// Send `fields` under `op` as a read-only caller and return the SQLSTATE.
async fn refused_code(
    server: &NativeTestServer,
    collection: &str,
    op: OpCode,
    fields: TextFields,
) -> Option<String> {
    let admin = create_api_key(
        &server.shared,
        &format!("bind_admin_{collection}"),
        vec![Role::Superuser],
    );
    let mut admin = authenticated_stream(server, admin).await;
    let create = send_sql(&mut admin, 2, &format!("CREATE COLLECTION {collection}")).await;
    assert_eq!(create.status, ResponseStatus::Ok, "create {collection}");
    drop(admin);

    let reader = create_api_key(
        &server.shared,
        &format!("bind_reader_{collection}"),
        vec![Role::ReadOnly],
    );
    let mut stream = authenticated_stream(server, reader).await;
    let response = send_request(&mut stream, 2, op, fields).await;
    assert_eq!(
        response.status,
        ResponseStatus::Error,
        "a read-only caller's {op:?} on {collection} is refused: {response:?}"
    );
    response.error.map(|error| error.code)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refused_point_put_binds_no_surrogate() {
    let server = NativeTestServer::start_authenticated().await;
    let body = nodedb_types::json_to_msgpack(&serde_json::json!({ "v": 1 })).expect("encode body");
    let code = refused_code(
        &server,
        "bind_point_put",
        OpCode::PointPut,
        TextFields {
            collection: Some("bind_point_put".into()),
            document_id: Some("k1".into()),
            data: Some(body),
            ..Default::default()
        },
    )
    .await;
    let bound_after = bound(&server, "bind_point_put", "k1");
    server.shutdown().await;
    assert_eq!(code.as_deref(), Some("42501"));
    assert!(!bound_after, "a refused PointPut binds no surrogate");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refused_document_upsert_binds_no_surrogate() {
    let server = NativeTestServer::start_authenticated().await;
    let body = nodedb_types::json_to_msgpack(&serde_json::json!({ "v": 1 })).expect("encode body");
    let code = refused_code(
        &server,
        "bind_upsert",
        OpCode::DocumentUpsert,
        TextFields {
            collection: Some("bind_upsert".into()),
            document_id: Some("k1".into()),
            data: Some(body),
            ..Default::default()
        },
    )
    .await;
    let bound_after = bound(&server, "bind_upsert", "k1");
    server.shutdown().await;
    assert_eq!(code.as_deref(), Some("42501"));
    assert!(!bound_after, "a refused DocumentUpsert binds no surrogate");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refused_vector_insert_binds_no_surrogate() {
    let server = NativeTestServer::start_authenticated().await;
    let code = refused_code(
        &server,
        "bind_vector",
        OpCode::VectorInsert,
        TextFields {
            collection: Some("bind_vector".into()),
            document_id: Some("k1".into()),
            vector: Some(vec![1.0, 0.0, 0.0]),
            ..Default::default()
        },
    )
    .await;
    let bound_after = bound(&server, "bind_vector", "k1");
    server.shutdown().await;
    assert_eq!(code.as_deref(), Some("42501"));
    assert!(!bound_after, "a refused VectorInsert binds no surrogate");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refused_edge_put_binds_no_endpoint_surrogate() {
    let server = NativeTestServer::start_authenticated().await;
    let code = refused_code(
        &server,
        "bind_edge",
        OpCode::EdgePut,
        TextFields {
            collection: Some("bind_edge".into()),
            from_node: Some("a".into()),
            to_node: Some("b".into()),
            edge_type: Some("L".into()),
            ..Default::default()
        },
    )
    .await;
    let bound_after = bound(&server, "bind_edge", "a") || bound(&server, "bind_edge", "b");
    server.shutdown().await;
    assert_eq!(code.as_deref(), Some("42501"));
    assert!(
        !bound_after,
        "a refused EdgePut binds no endpoint surrogate"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refused_vector_row_insert_binds_no_surrogate() {
    let server = NativeTestServer::start_authenticated().await;
    let body = nodedb_types::json_to_msgpack(&serde_json::json!({ "tag": "a" })).expect("body");
    let code = refused_code(
        &server,
        "bind_vector_row",
        OpCode::VectorInsert,
        TextFields {
            collection: Some("bind_vector_row".into()),
            document_id: Some("k1".into()),
            vector: Some(vec![1.0, 0.0, 0.0]),
            data: Some(body),
            ..Default::default()
        },
    )
    .await;
    let bound_after = bound(&server, "bind_vector_row", "k1");
    server.shutdown().await;
    assert_eq!(code.as_deref(), Some("42501"));
    assert!(
        !bound_after,
        "a refused vector row insert binds no surrogate"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refused_crdt_list_delete_binds_no_surrogate() {
    let server = NativeTestServer::start_authenticated().await;
    let code = refused_code(
        &server,
        "bind_crdt_list",
        OpCode::CrdtListDelete,
        TextFields {
            collection: Some("bind_crdt_list".into()),
            document_id: Some("k1".into()),
            list_path: Some("items".into()),
            list_index: Some(0),
            ..Default::default()
        },
    )
    .await;
    let bound_after = bound(&server, "bind_crdt_list", "k1");
    server.shutdown().await;
    assert_eq!(code.as_deref(), Some("42501"));
    assert!(!bound_after, "a refused CRDT list op binds no surrogate");
}
