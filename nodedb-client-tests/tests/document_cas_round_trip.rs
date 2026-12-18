// SPDX-License-Identifier: BUSL-1.1

//! End-to-end tests for optimistic document CAS (`document_get_with_version`
//! and `document_put_if_version`) over `NativeClient`.

use nodedb_client::native::pool::PoolConfig;
use nodedb_client::{Document, NativeClient, NodeDb, Value};
use nodedb_test_support::pgwire_harness::TestServer;

fn native(server: &TestServer) -> NativeClient {
    NativeClient::new(PoolConfig::new(
        format!("127.0.0.1:{}", server.native_port),
        nodedb_types::protocol::AuthMethod::Trust {
            username: "nodedb".into(),
        },
    ))
}

#[tokio::test]
async fn document_get_with_version_and_put_if_version_round_trip() {
    let server = TestServer::start().await;
    let client = native(&server);
    client
        .execute_sql(
            "CREATE COLLECTION passkeys WITH (engine='document_schemaless')",
            &[],
        )
        .await
        .expect("create collection");

    // Absent key returns None.
    assert_eq!(
        client
            .document_get_with_version("passkeys", "cred-1")
            .await
            .expect("get absent"),
        None
    );

    // Put on absent key with any version fails cleanly without creating the row.
    let mut initial = Document::new("cred-1");
    initial.set("sign_count", Value::Integer(1));
    initial.set("nested", {
        let mut inner = std::collections::HashMap::new();
        inner.insert("device".to_string(), Value::String("yubikey".into()));
        Value::Object(inner)
    });
    assert!(
        !client
            .document_put_if_version("passkeys", initial.clone(), 1)
            .await
            .expect("cas on absent")
    );
    assert_eq!(
        client
            .document_get_with_version("passkeys", "cred-1")
            .await
            .expect("still absent"),
        None
    );

    // (a) Seed document and verify get_with_version returns (doc, v1).
    client
        .document_put("passkeys", initial.clone())
        .await
        .expect("seed put");
    let (doc1, v1) = client
        .document_get_with_version("passkeys", "cred-1")
        .await
        .expect("get v1")
        .expect("doc present");
    assert_eq!(doc1.get("sign_count"), Some(&Value::Integer(1)));
    assert!(v1 > 0);

    // (b) put_if_version(doc, v1) succeeds and advances version to v2 > v1.
    let mut updated = doc1.clone();
    updated.set("sign_count", Value::Integer(2));
    assert!(
        client
            .document_put_if_version("passkeys", updated, v1)
            .await
            .expect("cas with v1")
    );
    let (doc2, v2) = client
        .document_get_with_version("passkeys", "cred-1")
        .await
        .expect("get v2")
        .expect("doc still present");
    assert!(v2 > v1, "version must advance: v1={v1}, v2={v2}");
    assert_eq!(doc2.get("sign_count"), Some(&Value::Integer(2)));

    // (c) put_if_version(doc, v1) fails with Ok(false) (stale version) and preserves v2 state.
    let mut stale = doc2.clone();
    stale.set("sign_count", Value::Integer(99));
    assert!(
        !client
            .document_put_if_version("passkeys", stale, v1)
            .await
            .expect("cas with stale v1")
    );
    let (doc_after_stale, v_after_stale) = client
        .document_get_with_version("passkeys", "cred-1")
        .await
        .expect("get after stale")
        .expect("doc still present");
    assert_eq!(v_after_stale, v2);
    assert_eq!(doc_after_stale.get("sign_count"), Some(&Value::Integer(2)));

    // (d) put_if_version after document_delete fails with Ok(false) (no resurrection).
    client
        .document_delete("passkeys", "cred-1")
        .await
        .expect("delete");
    let mut resurrect = doc2.clone();
    resurrect.set("sign_count", Value::Integer(3));
    assert!(
        !client
            .document_put_if_version("passkeys", resurrect, v2)
            .await
            .expect("cas after delete")
    );
    assert_eq!(
        client
            .document_get_with_version("passkeys", "cred-1")
            .await
            .expect("get after delete"),
        None
    );
}
