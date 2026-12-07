// SPDX-License-Identifier: BUSL-1.1

//! Wire-level authorization tests for `SHOW VECTOR INDEX` vs mutating
//! `ALTER VECTOR INDEX` operations (`SEAL`, `COMPACT`, `SET`).
//!
//! `SHOW VECTOR INDEX` requires `Permission::Read` on the target collection,
//! while `SEAL`, `COMPACT`, and `SET` preserve `require_owner_or_admin`.

use crate::harness::TestServer;

const PASSWORD: &str = "vi-grants-secret-73";

type QueryResult = Result<Vec<Vec<String>>, (Option<String>, String)>;

async fn create_role_user(server: &TestServer, user: &str, role: &str) {
    server
        .exec(&format!(
            "CREATE USER {user} WITH PASSWORD '{PASSWORD}' ROLE {role}"
        ))
        .await
        .unwrap_or_else(|e| panic!("create user {user}: {e}"));
}

async fn query_as(server: &TestServer, user: &str, sql: &str) -> QueryResult {
    let (client, handle) = server
        .connect_as(user, PASSWORD)
        .await
        .unwrap_or_else(|e| panic!("connect as {user}: {e}"));
    let result = match client.simple_query(sql).await {
        Ok(msgs) => Ok(msgs
            .into_iter()
            .filter_map(|m| match m {
                tokio_postgres::SimpleQueryMessage::Row(row) => Some(
                    (0..row.len())
                        .map(|i| row.get(i).unwrap_or("").to_string())
                        .collect(),
                ),
                _ => None,
            })
            .collect()),
        Err(e) => Err(if let Some(db) = e.as_db_error() {
            (Some(db.code().code().to_string()), db.message().to_string())
        } else {
            (None, e.to_string())
        }),
    };
    drop(client);
    handle.abort();
    result
}

fn assert_denied_42501(res: QueryResult, context: &str) {
    match res {
        Ok(rows) => panic!("{context}: expected 42501, got {rows:?}"),
        Err((sqlstate, msg)) => assert_eq!(
            sqlstate.as_deref(),
            Some("42501"),
            "{context}: expected 42501, got ({sqlstate:?}, {msg})"
        ),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn show_vector_index_requires_read_while_alter_still_requires_owner_or_admin() {
    let server = TestServer::start_with_ddl_authorization("owner").await;
    server
        .exec("CREATE ROLE vi_nobody")
        .await
        .expect("create role");
    create_role_user(&server, "vi_owner", "readwrite").await;
    create_role_user(&server, "vi_reader", "readonly").await;
    create_role_user(&server, "vi_stranger", "vi_nobody").await;

    query_as(
        &server,
        "vi_owner",
        "CREATE COLLECTION vi_vecs (embedding VECTOR(4))",
    )
    .await
    .expect("owner creates collection");
    query_as(
        &server,
        "vi_owner",
        "CREATE VECTOR INDEX vi_idx ON vi_vecs (embedding) METRIC cosine DIM 4",
    )
    .await
    .expect("owner creates vector index");
    query_as(
        &server,
        "vi_owner",
        "INSERT INTO vi_vecs { id: 'v1', embedding: [1.0, 0.0, 0.0, 0.0] }",
    )
    .await
    .expect("owner seeds vector row");

    // Ungranted stranger has no Read -> SHOW VECTOR INDEX denied 42501.
    assert_denied_42501(
        query_as(
            &server,
            "vi_stranger",
            "SHOW VECTOR INDEX status ON vi_vecs.embedding",
        )
        .await,
        "stranger SHOW VECTOR INDEX without Read",
    );

    // ReadOnly user holds Read -> SHOW VECTOR INDEX succeeds.
    let rows = query_as(
        &server,
        "vi_reader",
        "SHOW VECTOR INDEX status ON vi_vecs.embedding",
    )
    .await
    .expect("readonly SHOW VECTOR INDEX must succeed");
    assert!(
        rows.iter()
            .any(|r| r.first().map(String::as_str) == Some("dimensions")),
        "expected vector stats rows, got {rows:?}"
    );

    // ReadOnly reader must STILL be denied SEAL / COMPACT / SET in owner mode.
    for alter_sql in [
        "ALTER VECTOR INDEX ON vi_vecs.embedding SEAL",
        "ALTER VECTOR INDEX ON vi_vecs.embedding COMPACT",
        "ALTER VECTOR INDEX ON vi_vecs.embedding SET (ef_construction = 128)",
    ] {
        assert_denied_42501(query_as(&server, "vi_reader", alter_sql).await, alter_sql);
    }

    // Explicit SELECT grant allows SHOW VECTOR INDEX for stranger, not SEAL.
    server
        .exec("GRANT SELECT ON vi_vecs TO vi_stranger")
        .await
        .expect("grant select");
    query_as(
        &server,
        "vi_stranger",
        "SHOW VECTOR INDEX status ON vi_vecs.embedding",
    )
    .await
    .expect("stranger granted SELECT can SHOW VECTOR INDEX");
    assert_denied_42501(
        query_as(
            &server,
            "vi_stranger",
            "ALTER VECTOR INDEX ON vi_vecs.embedding SEAL",
        )
        .await,
        "stranger with SELECT cannot SEAL",
    );

    // Owner still controls SEAL / COMPACT / SET.
    for owner_sql in [
        "ALTER VECTOR INDEX ON vi_vecs.embedding SEAL",
        "ALTER VECTOR INDEX ON vi_vecs.embedding COMPACT",
        "ALTER VECTOR INDEX ON vi_vecs.embedding SET (ef_construction = 128)",
    ] {
        query_as(&server, "vi_owner", owner_sql)
            .await
            .unwrap_or_else(|e| panic!("owner {owner_sql}: {e:?}"));
    }
}
