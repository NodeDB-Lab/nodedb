// SPDX-License-Identifier: BUSL-1.1

//! Wire tests verifying `FACET_COUNTS` and `SEARCH_WITH_FACETS` enforce RBAC,
//! row-level security, fenced permission-tree filtering, and column redaction
//! refusals.

use std::collections::BTreeMap;

use crate::harness::TestServer;

fn test_secret(label: &str) -> String {
    format!("{label}-{}-pw", std::process::id())
}

async fn query_json_as(
    server: &TestServer,
    user: &str,
    pw: &str,
    sql: &str,
) -> Result<serde_json::Value, (String, String)> {
    let (client, handle) = server
        .connect_as(user, pw)
        .await
        .map_err(|e| (String::new(), e))?;
    let res = client.simple_query(sql).await;
    drop(client);
    handle.abort();
    match res {
        Ok(msgs) => {
            let mut joined = String::new();
            for m in msgs {
                if let tokio_postgres::SimpleQueryMessage::Row(row) = m {
                    for i in 0..row.len() {
                        joined.push_str(row.get(i).unwrap_or(""));
                    }
                }
            }
            let parsed = serde_json::from_str(&joined).unwrap_or_else(|e| {
                panic!("expected JSON payload from {sql}, got '{joined}': {e}")
            });
            Ok(parsed)
        }
        Err(e) => Err(e.as_db_error().map_or_else(
            || (String::new(), e.to_string()),
            |db| (db.code().code().to_string(), db.message().to_string()),
        )),
    }
}

fn kind_counts(facet_map: &serde_json::Value) -> BTreeMap<String, u64> {
    let mut out = BTreeMap::new();
    let Some(items) = facet_map.get("kind").and_then(|v| v.as_array()) else {
        return out;
    };
    for item in items {
        if let (Some(val), Some(cnt)) = (
            item.get("value").and_then(|v| v.as_str()),
            item.get("count").and_then(|v| v.as_u64()),
        ) {
            out.insert(val.to_owned(), cnt);
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn facet_counts_and_search_with_facets_enforce_rbac_and_rls() {
    let server = TestServer::start().await;
    let stranger_pw = test_secret("fct_stranger");
    let reader_pw = test_secret("fct_reader");

    for sql in [
        "CREATE COLLECTION fct_items (id TEXT PRIMARY KEY, kind TEXT, owner TEXT, secret_tag TEXT) \
         WITH (engine='document_strict')",
        "INSERT INTO fct_items (id, kind, owner, secret_tag) VALUES \
         ('a1', 'book', 'fct_reader', 's1'), \
         ('a2', 'book', 'fct_reader', 's2'), \
         ('b1', 'video', 'other_user', 's3')",
        "CREATE ROLE fct_nobody",
        &format!("CREATE USER fct_stranger PASSWORD '{stranger_pw}' ROLE fct_nobody"),
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    server
        .create_user("fct_reader", &reader_pw, "readwrite")
        .await;
    server
        .exec("CREATE RLS POLICY fct_read_pol ON fct_items FOR READ USING (owner = $auth.username)")
        .await
        .expect("create rls policy");

    // Unauthorized role receives 42501 on both facet entry points.
    for sql in [
        "SELECT FACET_COUNTS(collection => 'fct_items', fields => ['kind'])",
        "SELECT SEARCH_WITH_FACETS(query => 'SELECT id, kind FROM fct_items', facets => ['kind'])",
    ] {
        let err = query_json_as(&server, "fct_stranger", &stranger_pw, sql)
            .await
            .expect_err("stranger must be denied");
        assert_eq!(err.0, "42501", "{sql}: {err:?}");
    }

    // Read RLS restricts FACET_COUNTS and SEARCH_WITH_FACETS to caller's rows only.
    let counts = query_json_as(
        &server,
        "fct_reader",
        &reader_pw,
        "SELECT FACET_COUNTS(collection => 'fct_items', fields => ['kind'])",
    )
    .await
    .expect("reader FACET_COUNTS");
    assert_eq!(
        kind_counts(&counts),
        BTreeMap::from([("book".to_owned(), 2)]),
        "RLS must hide other_user's video row from FACET_COUNTS"
    );

    let combined = query_json_as(
        &server,
        "fct_reader",
        &reader_pw,
        "SELECT SEARCH_WITH_FACETS(query => 'SELECT id, kind FROM fct_items ORDER BY id', \
         facets => ['kind'])",
    )
    .await
    .expect("reader SEARCH_WITH_FACETS");
    let result_ids: Vec<&str> = combined["results"]
        .as_array()
        .expect("results array")
        .iter()
        .filter_map(|r| r.get("id").and_then(|v| v.as_str()))
        .collect();
    assert_eq!(result_ids, vec!["a1", "a2"]);
    assert_eq!(
        kind_counts(&combined["facets"]),
        BTreeMap::from([("book".to_owned(), 2)]),
        "RLS must hide other_user's video row from SEARCH_WITH_FACETS facets"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn facet_counts_and_search_with_facets_enforce_permission_tree_and_redaction() {
    let server = TestServer::start().await;
    let user_pw = test_secret("fct_pt_user");

    for sql in [
        "CREATE COLLECTION fct_pt_docs (id TEXT PRIMARY KEY, parent_id TEXT, kind TEXT, \
         secret_tag TEXT) WITH (engine='document_strict')",
        "INSERT INTO fct_pt_docs (id, parent_id, kind, secret_tag) VALUES \
         ('root', NULL, 'folder', 'sec_a'), \
         ('child', 'root', 'doc', 'sec_b'), \
         ('other', NULL, 'hidden', 'sec_c')",
        "CREATE COLLECTION fct_pt_grants",
        "ALTER COLLECTION fct_pt_docs SET PERMISSION_TREE = '{\
            \"resource_column\":\"id\",\
            \"graph_index\":\"fct_pt_idx\",\
            \"permission_table\":\"fct_pt_grants\"\
        }'",
        "CREATE ROLE fct_pt_role",
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    server
        .create_user("fct_pt_user", &user_pw, "readwrite")
        .await;
    server
        .exec("GRANT ROLE fct_pt_role TO fct_pt_user")
        .await
        .expect("grant fct_pt_role");

    // No grants yet -> zero facet buckets returned.
    let empty_facets = query_json_as(
        &server,
        "fct_pt_user",
        &user_pw,
        "SELECT FACET_COUNTS(collection => 'fct_pt_docs', fields => ['kind'])",
    )
    .await
    .expect("empty tree facets");
    assert!(
        kind_counts(&empty_facets).is_empty(),
        "ungranted user must see no facets: {empty_facets}"
    );

    // Grant viewer on 'root' -> 'root' and descendant 'child' appear immediately via fenced view.
    server
        .exec(
            "INSERT INTO fct_pt_grants (resource_id, grantee, level, inherited) \
             VALUES ('root', 'fct_pt_role', 'viewer', false)",
        )
        .await
        .expect("grant root");

    let granted_facets = query_json_as(
        &server,
        "fct_pt_user",
        &user_pw,
        "SELECT FACET_COUNTS(collection => 'fct_pt_docs', fields => ['kind'])",
    )
    .await
    .expect("granted tree facets");
    assert_eq!(
        kind_counts(&granted_facets),
        BTreeMap::from([("doc".to_owned(), 1), ("folder".to_owned(), 1)]),
        "granted subtree must include root+child only: {granted_facets}"
    );

    let granted_search = query_json_as(
        &server,
        "fct_pt_user",
        &user_pw,
        "SELECT SEARCH_WITH_FACETS(query => 'SELECT id, kind FROM fct_pt_docs ORDER BY id', \
         facets => ['kind'])",
    )
    .await
    .expect("granted search with facets");
    assert_eq!(
        kind_counts(&granted_search["facets"]),
        BTreeMap::from([("doc".to_owned(), 1), ("folder".to_owned(), 1)])
    );

    // Revoking 'root' must immediately drop facet counts back to empty.
    server
        .exec("DELETE FROM fct_pt_grants WHERE resource_id = 'root' AND grantee = 'fct_pt_role'")
        .await
        .expect("revoke root");
    let after_revoke = query_json_as(
        &server,
        "fct_pt_user",
        &user_pw,
        "SELECT FACET_COUNTS(collection => 'fct_pt_docs', fields => ['kind'])",
    )
    .await
    .expect("facets after revoke");
    assert!(
        kind_counts(&after_revoke).is_empty(),
        "revoked grant must drop facets immediately: {after_revoke}"
    );

    // Re-grant and add redaction policy on secret_tag.
    server
        .exec(
            "INSERT INTO fct_pt_grants (resource_id, grantee, level, inherited) \
             VALUES ('root', 'fct_pt_role', 'viewer', false)",
        )
        .await
        .expect("regrant root");
    server
        .exec("CREATE REDACTION POLICY fct_red_pol ON fct_pt_docs FOR ROLE readwrite (secret_tag MASK '***')")
        .await
        .expect("create redaction policy");

    // Redacted facet field and redacted filter column are refused with 42501.
    for sql in [
        "SELECT FACET_COUNTS(collection => 'fct_pt_docs', fields => ['secret_tag'])",
        "SELECT FACET_COUNTS(collection => 'fct_pt_docs', filter => 'secret_tag = ''sec_a''', fields => ['kind'])",
        "SELECT SEARCH_WITH_FACETS(query => 'SELECT id, kind FROM fct_pt_docs', facets => ['secret_tag'])",
    ] {
        let err = query_json_as(&server, "fct_pt_user", &user_pw, sql)
            .await
            .expect_err("redacted facet read must be refused");
        assert_eq!(err.0, "42501", "{sql}: {err:?}");
    }

    // Unruled field remains allowed.
    let unruled = query_json_as(
        &server,
        "fct_pt_user",
        &user_pw,
        "SELECT FACET_COUNTS(collection => 'fct_pt_docs', fields => ['kind'])",
    )
    .await
    .expect("unruled facet field stays allowed");
    assert_eq!(
        kind_counts(&unruled),
        BTreeMap::from([("doc".to_owned(), 1), ("folder".to_owned(), 1)])
    );
}
