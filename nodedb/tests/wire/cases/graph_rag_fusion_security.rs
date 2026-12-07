// SPDX-License-Identifier: BUSL-1.1

//! Wire tests verifying `GRAPH RAG FUSION`, `SEARCH ... USING FUSION`, and
//! native `OpCode::GraphRagFusion` enforce fenced permission trees, RLS read
//! policies, and redaction refusals.

use nodedb_test_support::native_harness::{open_trust_session, send_request};
use nodedb_types::protocol::opcodes::ResponseStatus;
use nodedb_types::protocol::{OpCode, TextFields};

use crate::harness::TestServer;

fn test_secret(label: &str) -> String {
    format!("{label}-{}-pw", std::process::id())
}

async fn run_fusion_sql_as(
    server: &TestServer,
    user: &str,
    pw: &str,
    sql: &str,
) -> Result<usize, (String, String)> {
    let (client, handle) = server
        .connect_as(user, pw)
        .await
        .map_err(|e| (String::new(), e))?;
    let res = client.simple_query(sql).await;
    drop(client);
    handle.abort();
    match res {
        Ok(msgs) => Ok(msgs
            .iter()
            .filter(|m| matches!(m, tokio_postgres::SimpleQueryMessage::Row(_)))
            .count()),
        Err(e) => Err(e.as_db_error().map_or_else(
            || (String::new(), e.to_string()),
            |db| (db.code().code().to_string(), db.message().to_string()),
        )),
    }
}

async fn send_native_fusion(
    port: u16,
    user: &str,
    seq: u64,
    collection: &str,
) -> Result<(), (String, String)> {
    let mut stream = open_trust_session(port, user).await;
    let resp = send_request(
        &mut stream,
        seq,
        OpCode::GraphRagFusion,
        TextFields {
            collection: Some(collection.to_string()),
            query_vector: Some(vec![1.0, 0.0]),
            vector_field: Some("emb".to_string()),
            vector_top_k: Some(2),
            expansion_depth: Some(1),
            edge_labels: Some(vec!["link".to_string()]),
            final_top_k: Some(2),
            ..Default::default()
        },
    )
    .await;
    match resp.status {
        ResponseStatus::Ok => Ok(()),
        ResponseStatus::Error => {
            let err = resp.error.expect("error payload");
            Err((err.code, err.message))
        }
        other => Err((String::new(), format!("unexpected status: {other:?}"))),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rag_fusion_enforces_fenced_permission_tree_and_drop() {
    let server = TestServer::start().await;
    let reader_pw = test_secret("rag_pt_reader");

    for sql in [
        "CREATE COLLECTION rag_pt_docs (id TEXT PRIMARY KEY, parent_id TEXT, emb VECTOR(2)) \
         WITH (engine='document_strict')",
        "CREATE VECTOR INDEX idx_rag_pt ON rag_pt_docs (emb) METRIC cosine DIM 2",
        "INSERT INTO rag_pt_docs (id, parent_id, emb) VALUES \
         ('d1', NULL, '[1.0, 0.0]'), \
         ('d2', 'd1', '[0.0, 1.0]')",
        "GRAPH INSERT EDGE IN 'rag_pt_docs' FROM 'd1' TO 'd2' TYPE 'link'",
        "CREATE COLLECTION rag_pt_grants",
        "ALTER COLLECTION rag_pt_docs SET PERMISSION_TREE = '{\
            \"resource_column\":\"id\",\
            \"graph_index\":\"rag_pt_tree\",\
            \"permission_table\":\"rag_pt_grants\"\
        }'",
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    server
        .create_user("rag_pt_reader", &reader_pw, "readwrite")
        .await;

    let dsl = "GRAPH RAG FUSION ON rag_pt_docs QUERY ARRAY[1.0, 0.0] VECTOR_FIELD 'emb' \
               VECTOR_TOP_K 2 EXPANSION_DEPTH 1 EDGE_LABEL 'link' FINAL_TOP_K 2";
    let search = "SEARCH rag_pt_docs USING FUSION(ARRAY[1.0, 0.0] VECTOR_FIELD 'emb' \
                  VECTOR_TOP_K 2 DEPTH 1 LABEL 'link' TOP 2)";

    // Non-superuser must be refused with 0A000 on SQL and native RAG fusion.
    for sql in [dsl, search] {
        let err = run_fusion_sql_as(&server, "rag_pt_reader", &reader_pw, sql)
            .await
            .expect_err("governed collection must refuse non-superuser RAG fusion");
        assert_eq!(err.0, "0A000", "{sql}: {err:?}");
    }
    let native_err = send_native_fusion(server.native_port, "rag_pt_reader", 10, "rag_pt_docs")
        .await
        .expect_err("governed collection must refuse native RAG fusion");
    assert_eq!(native_err.0, "0A000", "{native_err:?}");

    // Superuser bypass still executes.
    let hits = server.fusion_hits(dsl).await.expect("superuser fusion");
    assert!(!hits.is_empty());

    // Dropping the permission tree must be observed via fenced permission_view.
    server
        .exec("ALTER COLLECTION rag_pt_docs DROP PERMISSION_TREE")
        .await
        .expect("drop permission tree");
    for sql in [dsl, search] {
        assert!(
            run_fusion_sql_as(&server, "rag_pt_reader", &reader_pw, sql)
                .await
                .is_ok(),
            "{sql} must succeed once permission tree is dropped"
        );
    }
    send_native_fusion(server.native_port, "rag_pt_reader", 11, "rag_pt_docs")
        .await
        .expect("native fusion succeeds once permission tree is dropped");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rag_fusion_enforces_rls_and_redaction_refusal() {
    let server = TestServer::start().await;
    let masked_pw = test_secret("rag_masked_user");
    let clean_pw = test_secret("rag_clean_user");

    for sql in [
        "CREATE COLLECTION rag_rls_docs (id TEXT PRIMARY KEY, owner TEXT, emb VECTOR(2)) \
         WITH (engine='document_strict')",
        "CREATE VECTOR INDEX idx_rag_rls ON rag_rls_docs (emb) METRIC cosine DIM 2",
        "INSERT INTO rag_rls_docs (id, owner, emb) VALUES \
         ('a1', 'rag_masked_user', '[1.0, 0.0]'), \
         ('a2', 'other', '[0.0, 1.0]')",
        "GRAPH INSERT EDGE IN 'rag_rls_docs' FROM 'a1' TO 'a2' TYPE 'link'",
        "CREATE RLS POLICY rag_rls_pol ON rag_rls_docs FOR READ USING (owner = $auth.username)",
        "CREATE COLLECTION rag_red_docs (id TEXT PRIMARY KEY, secret TEXT, emb VECTOR(2)) \
         WITH (engine='document_strict')",
        "CREATE VECTOR INDEX idx_rag_red ON rag_red_docs (emb) METRIC cosine DIM 2",
        "INSERT INTO rag_red_docs (id, secret, emb) VALUES \
         ('b1', 'top-secret', '[1.0, 0.0]'), \
         ('b2', 'hidden', '[0.0, 1.0]')",
        "GRAPH INSERT EDGE IN 'rag_red_docs' FROM 'b1' TO 'b2' TYPE 'link'",
        "CREATE ROLE rag_masked_role",
        "CREATE REDACTION POLICY rag_red_pol ON rag_red_docs FOR ROLE rag_masked_role \
         (secret MASK '***')",
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    server
        .create_user("rag_masked_user", &masked_pw, "readwrite")
        .await;
    server
        .exec("GRANT ROLE rag_masked_role TO rag_masked_user")
        .await
        .expect("grant rag_masked_role");
    server
        .create_user("rag_clean_user", &clean_pw, "readwrite")
        .await;

    // 1. Read RLS refuses SQL and native RAG fusion with 0A000.
    for sql in [
        "GRAPH RAG FUSION ON rag_rls_docs QUERY ARRAY[1.0, 0.0] VECTOR_FIELD 'emb' \
         VECTOR_TOP_K 2 EXPANSION_DEPTH 1 EDGE_LABEL 'link' FINAL_TOP_K 2",
        "SEARCH rag_rls_docs USING FUSION(ARRAY[1.0, 0.0] VECTOR_FIELD 'emb' \
         VECTOR_TOP_K 2 DEPTH 1 LABEL 'link' TOP 2)",
    ] {
        let err = run_fusion_sql_as(&server, "rag_masked_user", &masked_pw, sql)
            .await
            .expect_err("RLS read policy must refuse RAG fusion");
        assert_eq!(err.0, "0A000", "{sql}: {err:?}");
    }
    let native_rls_err =
        send_native_fusion(server.native_port, "rag_masked_user", 20, "rag_rls_docs")
            .await
            .expect_err("RLS read policy must refuse native RAG fusion");
    assert_eq!(native_rls_err.0, "0A000", "{native_rls_err:?}");

    // 2. Redaction policy refuses ruled role (42501), permits unruled role.
    for sql in [
        "GRAPH RAG FUSION ON rag_red_docs QUERY ARRAY[1.0, 0.0] VECTOR_FIELD 'emb' \
         VECTOR_TOP_K 2 EXPANSION_DEPTH 1 EDGE_LABEL 'link' FINAL_TOP_K 2",
        "SEARCH rag_red_docs USING FUSION(ARRAY[1.0, 0.0] VECTOR_FIELD 'emb' \
         VECTOR_TOP_K 2 DEPTH 1 LABEL 'link' TOP 2)",
    ] {
        let err = run_fusion_sql_as(&server, "rag_masked_user", &masked_pw, sql)
            .await
            .expect_err("redacted collection must refuse RAG fusion for ruled role");
        assert_eq!(err.0, "42501", "{sql}: {err:?}");

        assert!(
            run_fusion_sql_as(&server, "rag_clean_user", &clean_pw, sql)
                .await
                .is_ok(),
            "unruled role must still execute RAG fusion: {sql}"
        );
    }
    let native_red_err =
        send_native_fusion(server.native_port, "rag_masked_user", 21, "rag_red_docs")
            .await
            .expect_err("redacted collection must refuse native RAG fusion");
    assert_eq!(native_red_err.0, "42501", "{native_red_err:?}");
    send_native_fusion(server.native_port, "rag_clean_user", 22, "rag_red_docs")
        .await
        .expect("unruled role executes native RAG fusion");
}
