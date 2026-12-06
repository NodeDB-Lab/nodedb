// SPDX-License-Identifier: BUSL-1.1

//! End-to-end pgwire regression suite for GitHub issue #543:
//! session identity, database context, encoding helpers, `DEFAULT current_user`,
//! predicates/assignments across engines, simple & extended protocol, and plan
//! cache isolation across users, databases, and client encodings.

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_postgres::SimpleQueryMessage;

use crate::harness::TestServer;

const U2_PASS: &str = "u2-password-1";

async fn exec_sql(client: &tokio_postgres::Client, sql: &str) {
    client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("SQL failed: {sql}\nerr: {e:?}"));
}

async fn simple_rows(client: &tokio_postgres::Client, sql: &str) -> Vec<String> {
    let msgs = client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("query failed: {sql}\nerr: {e:?}"));
    msgs.into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(row) => {
                let cols: Vec<&str> = (0..row.len())
                    .map(|i| row.get(i).unwrap_or("<NULL>"))
                    .collect();
                Some(cols.join("|"))
            }
            _ => None,
        })
        .collect()
}

async fn simple_one(client: &tokio_postgres::Client, sql: &str) -> String {
    let mut rows = simple_rows(client, sql).await;
    assert_eq!(rows.len(), 1, "expected 1 row for `{sql}`, got: {rows:?}");
    rows.remove(0)
}

async fn simple_affected(client: &tokio_postgres::Client, sql: &str) -> u64 {
    let msgs = client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerr: {e:?}"));
    msgs.into_iter()
        .find_map(|m| match m {
            SimpleQueryMessage::CommandComplete(n) => Some(n),
            _ => None,
        })
        .unwrap_or_else(|| panic!("expected CommandComplete for `{sql}`"))
}

async fn ext_row_strings(client: &tokio_postgres::Client, sql: &str, cols: usize) -> Vec<String> {
    let stmt = client
        .prepare(sql)
        .await
        .unwrap_or_else(|e| panic!("prepare failed: {sql}\nerr: {e:?}"));
    let rows = client
        .query(&stmt, &[])
        .await
        .unwrap_or_else(|e| panic!("execute failed: {sql}\nerr: {e:?}"));
    rows.into_iter()
        .map(|row| {
            (0..cols)
                .map(|i| row.get::<_, Option<&str>>(i).unwrap_or("<NULL>").to_owned())
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect()
}

fn pg_msg(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + body.len());
    out.push(tag);
    out.extend_from_slice(&((4 + body.len()) as i32).to_be_bytes());
    out.extend_from_slice(body);
    out
}

async fn pg_read_msg(stream: &mut TcpStream) -> (u8, Vec<u8>) {
    let mut hdr = [0u8; 5];
    stream.read_exact(&mut hdr).await.expect("read pg header");
    let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
    let mut body = vec![0u8; len.saturating_sub(4)];
    stream.read_exact(&mut body).await.expect("read pg body");
    (hdr[0], body)
}

async fn raw_extended_oid0_text(port: u16, sql: &str, arg: &str) -> Vec<Option<String>> {
    let mut stream = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("connect");
    let payload = b"user\0nodedb\0database\0default\0\0";
    let mut startup = Vec::with_capacity(8 + payload.len());
    startup.extend_from_slice(&((8 + payload.len()) as i32).to_be_bytes());
    startup.extend_from_slice(&196_608i32.to_be_bytes());
    startup.extend_from_slice(payload);
    stream.write_all(&startup).await.expect("send startup");
    loop {
        let (tag, body) = pg_read_msg(&mut stream).await;
        match tag {
            b'Z' => break,
            b'E' => panic!("startup error: {}", String::from_utf8_lossy(&body)),
            _ => {}
        }
    }

    let mut parse = vec![0u8];
    parse.extend_from_slice(sql.as_bytes());
    parse.push(0);
    parse.extend_from_slice(&1i16.to_be_bytes());
    parse.extend_from_slice(&0u32.to_be_bytes());

    let mut bind = vec![0u8, 0u8];
    bind.extend_from_slice(&1i16.to_be_bytes());
    bind.extend_from_slice(&0i16.to_be_bytes());
    bind.extend_from_slice(&1i16.to_be_bytes());
    bind.extend_from_slice(&(arg.len() as i32).to_be_bytes());
    bind.extend_from_slice(arg.as_bytes());
    bind.extend_from_slice(&1i16.to_be_bytes());
    bind.extend_from_slice(&0i16.to_be_bytes());

    let mut batch = pg_msg(b'P', &parse);
    batch.extend_from_slice(&pg_msg(b'B', &bind));
    batch.extend_from_slice(&pg_msg(b'E', &[0, 0, 0, 0, 0]));
    batch.extend_from_slice(&pg_msg(b'S', &[]));
    stream.write_all(&batch).await.expect("send extended batch");

    let mut row = Vec::new();
    loop {
        let (tag, body) = pg_read_msg(&mut stream).await;
        match tag {
            b'Z' => break,
            b'E' => panic!("extended error: {}", String::from_utf8_lossy(&body)),
            b'D' => {
                let cols = i16::from_be_bytes([body[0], body[1]]) as usize;
                let mut pos = 2usize;
                for _ in 0..cols {
                    let n = i32::from_be_bytes(body[pos..pos + 4].try_into().expect("4 bytes"));
                    pos += 4;
                    if n < 0 {
                        row.push(None);
                    } else {
                        let end = pos + n as usize;
                        row.push(Some(String::from_utf8_lossy(&body[pos..end]).into_owned()));
                        pos = end;
                    }
                }
            }
            _ => {}
        }
    }
    row
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn session_and_encoding_functions_work_in_simple_and_extended_protocols() {
    let server = TestServer::start().await;
    let client = &server.client;

    assert_eq!(
        simple_one(
            client,
            "SELECT current_user, session_user, current_role, user"
        )
        .await,
        "nodedb|nodedb|nodedb|nodedb"
    );
    assert_eq!(
        simple_one(
            client,
            "SELECT current_catalog, current_schema(), current_database()"
        )
        .await,
        "default|public|default"
    );
    assert_eq!(
        simple_one(
            client,
            "SELECT pg_encoding_to_char(6), pg_encoding_to_char(0), pg_encoding_to_char(8), pg_encoding_to_char(999)"
        )
        .await,
        "UTF8|SQL_ASCII|LATIN1|"
    );
    assert_eq!(
        simple_one(client, "SELECT pg_encoding_to_char(NULL)").await,
        "<NULL>"
    );
    assert_eq!(
        simple_one(client, "SELECT pg_client_encoding()").await,
        "UTF8"
    );

    // SET/RESET client_encoding updates pg_client_encoding() live.
    exec_sql(client, "SET client_encoding = 'LATIN1'").await;
    assert_eq!(
        simple_one(client, "SELECT pg_client_encoding()").await,
        "LATIN1"
    );
    assert_eq!(
        ext_row_strings(client, "SELECT pg_client_encoding()", 1).await,
        vec!["LATIN1".to_owned()]
    );
    exec_sql(client, "RESET client_encoding").await;
    assert_eq!(
        simple_one(client, "SELECT pg_client_encoding()").await,
        "UTF8"
    );

    // Extended protocol: zero-arg session functions and parameterized pg_encoding_to_char($1).
    assert_eq!(
        ext_row_strings(
            client,
            "SELECT current_user, session_user, current_role, user, current_catalog, current_database()",
            6
        )
        .await,
        vec!["nodedb|nodedb|nodedb|nodedb|default|default".to_owned()]
    );

    let enc_stmt = client
        .prepare("SELECT pg_encoding_to_char($1)")
        .await
        .expect("prepare pg_encoding_to_char($1)");
    assert_eq!(
        client
            .query_one(&enc_stmt, &[&6i32])
            .await
            .expect("exec 6")
            .get::<_, &str>(0),
        "UTF8"
    );
    assert_eq!(
        client
            .query_one(&enc_stmt, &[&0i32])
            .await
            .expect("exec 0")
            .get::<_, &str>(0),
        "SQL_ASCII"
    );
    assert_eq!(
        client
            .query_one(&enc_stmt, &[&999i32])
            .await
            .expect("exec 999")
            .get::<_, &str>(0),
        ""
    );
    let null_id: Option<i32> = None;
    assert_eq!(
        client
            .query_one(&enc_stmt, &[&null_id])
            .await
            .expect("exec NULL")
            .get::<_, Option<&str>>(0),
        None
    );

    // psql \bind sends OID 0 + text bytes over pgwire; Describe infers INT4 so '6' binds cleanly.
    assert_eq!(
        raw_extended_oid0_text(server.pg_port, "SELECT pg_encoding_to_char($1)", "6").await,
        vec![Some("UTF8".to_owned())]
    );

    // Non-integer argument must fail cleanly with a type error.
    assert!(
        client
            .simple_query("SELECT pg_encoding_to_char('bad_encoding')")
            .await
            .is_err(),
        "pg_encoding_to_char('bad_encoding') must fail"
    );

    // Common client probe for database encoding plans and runs cleanly (returns 0 rows today).
    let probe = simple_rows(
        client,
        "SELECT pg_encoding_to_char(encoding) FROM pg_database WHERE datname = current_database()",
    )
    .await;
    assert!(
        probe.is_empty(),
        "expected 0 rows from pg_database probe, got: {probe:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn non_superuser_sees_real_login_across_engines_and_dml_shapes() {
    let server = TestServer::start_password().await;
    let su = &server.client;

    exec_sql(su, &format!("CREATE USER u2 WITH PASSWORD '{U2_PASS}'")).await;
    exec_sql(su, "GRANT CONNECT ON DATABASE default TO u2").await;

    // Document (strict), schemaless, columnar, and KV tables covering all #543 DML cases.
    exec_sql(
        su,
        "CREATE COLLECTION audit_strict (id TEXT PRIMARY KEY, who TEXT DEFAULT current_user, note TEXT) WITH (engine='document_strict')",
    )
    .await;
    exec_sql(
        su,
        "CREATE COLLECTION own_strict (id TEXT PRIMARY KEY, owner TEXT, note TEXT) WITH (engine='document_strict')",
    )
    .await;
    exec_sql(
        su,
        "INSERT INTO own_strict (id, owner, note) VALUES ('n', 'nodedb', 'superuser row'), ('u', 'u2', 'u2 row')",
    )
    .await;

    exec_sql(
        su,
        "CREATE COLLECTION audit_col (id TEXT PRIMARY KEY, who TEXT DEFAULT current_user, note TEXT) WITH (engine='columnar')",
    )
    .await;
    exec_sql(
        su,
        "CREATE COLLECTION own_col (id TEXT PRIMARY KEY, owner TEXT, note TEXT) WITH (engine='columnar')",
    )
    .await;
    exec_sql(
        su,
        "INSERT INTO own_col (id, owner, note) VALUES ('n', 'nodedb', 'superuser row'), ('u', 'u2', 'u2 row')",
    )
    .await;

    exec_sql(
        su,
        "CREATE COLLECTION audit_kv (key TEXT PRIMARY KEY, who TEXT DEFAULT current_user, note TEXT) WITH (engine='kv')",
    )
    .await;
    exec_sql(
        su,
        "CREATE COLLECTION own_kv (key TEXT PRIMARY KEY, owner TEXT, note TEXT) WITH (engine='kv')",
    )
    .await;
    exec_sql(
        su,
        "INSERT INTO own_kv (key, owner, note) VALUES ('n', 'nodedb', 'superuser row'), ('u', 'u2', 'u2 row')",
    )
    .await;

    exec_sql(
        su,
        "CREATE COLLECTION own_sl (id TEXT PRIMARY KEY, owner TEXT, note TEXT)",
    )
    .await;
    exec_sql(
        su,
        "INSERT INTO own_sl (id, owner, note) VALUES ('n', 'nodedb', 'superuser row'), ('u', 'u2', 'u2 row')",
    )
    .await;

    // Warm the session plan cache as superuser before connecting as u2.
    assert_eq!(simple_one(su, "SELECT current_user").await, "nodedb");
    assert_eq!(
        simple_one(
            su,
            "SELECT id, owner FROM own_strict WHERE owner = current_user"
        )
        .await,
        "n|nodedb"
    );

    let (u2, u2_conn) = server
        .connect_as("u2", U2_PASS)
        .await
        .expect("connect as u2");

    // Session functions for u2 (simple + extended) must never reuse nodedb cache.
    assert_eq!(
        simple_one(&u2, "SELECT current_user, session_user, current_role, user").await,
        "u2|u2|u2|u2"
    );
    assert_eq!(
        ext_row_strings(
            &u2,
            "SELECT current_user, session_user, current_role, user, upper(current_user)",
            5
        )
        .await,
        vec!["u2|u2|u2|u2|U2".to_owned()]
    );
    assert!(
        u2.simple_query("SHOW SESSIONS").await.is_err(),
        "u2 must remain a non-superuser"
    );

    // Strict, columnar, and KV: DEFAULT current_user (omitted + explicit DEFAULT) and VALUES (current_user).
    for (tbl, pk) in [
        ("audit_strict", "id"),
        ("audit_col", "id"),
        ("audit_kv", "key"),
    ] {
        exec_sql(
            &u2,
            &format!("INSERT INTO {tbl} ({pk}, note) VALUES ('a', 'omitted')"),
        )
        .await;
        exec_sql(
            &u2,
            &format!(
                "INSERT INTO {tbl} ({pk}, who, note) VALUES ('b', DEFAULT, 'explicit_default')"
            ),
        )
        .await;
        let ret = simple_one(
            &u2,
            &format!(
                "INSERT INTO {tbl} ({pk}, who, note) VALUES (current_user, current_user, current_database()) RETURNING {pk}, who, note"
            ),
        )
        .await;
        assert_eq!(ret, "u2|u2|default", "RETURNING mismatch on {tbl}");

        assert_eq!(
            simple_rows(&u2, &format!("SELECT {pk}, who FROM {tbl} ORDER BY {pk}")).await,
            vec!["a|u2".to_owned(), "b|u2".to_owned(), "u2|u2".to_owned()],
            "stored values mismatch on {tbl}"
        );
    }

    // Schemaless VALUES (current_user) + PK current_user + UPSERT + RETURNING.
    let sl_ret = simple_one(
        &u2,
        "INSERT INTO own_sl (id, owner, note) VALUES (current_user, current_user, current_database()) RETURNING id, owner, note",
    )
    .await;
    assert_eq!(sl_ret, "u2|u2|default");
    exec_sql(
        &u2,
        "UPSERT INTO own_kv (key, owner, note) VALUES (current_user, current_user, current_database())",
    )
    .await;
    assert_eq!(
        simple_one(
            &u2,
            "SELECT key, owner, note FROM own_kv WHERE key = current_user"
        )
        .await,
        "u2|u2|default"
    );
    exec_sql(&u2, "DELETE FROM own_kv WHERE key = current_user").await;
    exec_sql(&u2, "DELETE FROM own_sl WHERE id = current_user").await;

    // ALTER TABLE ADD COLUMN DEFAULT current_user as u2 backfills existing rows on strict & columnar.
    exec_sql(
        &u2,
        "ALTER COLLECTION audit_strict ADD COLUMN added_by TEXT DEFAULT current_user",
    )
    .await;
    exec_sql(
        &u2,
        "ALTER COLLECTION audit_col ADD COLUMN added_by TEXT DEFAULT current_user",
    )
    .await;
    assert_eq!(
        simple_rows(&u2, "SELECT id, added_by FROM audit_strict ORDER BY id").await,
        vec!["a|u2".to_owned(), "b|u2".to_owned(), "u2|u2".to_owned()]
    );
    assert_eq!(
        simple_rows(&u2, "SELECT id, added_by FROM audit_col ORDER BY id").await,
        vec!["a|u2".to_owned(), "b|u2".to_owned(), "u2|u2".to_owned()]
    );

    // WHERE owner = current_user, flipped current_user = owner, UPDATE SET, and DELETE across all 4 engines.
    for (tbl, pk) in [
        ("own_strict", "id"),
        ("own_col", "id"),
        ("own_kv", "key"),
        ("own_sl", "id"),
    ] {
        assert_eq!(
            simple_rows(
                &u2,
                &format!("SELECT {pk}, owner FROM {tbl} WHERE owner = current_user")
            )
            .await,
            vec!["u|u2".to_owned()],
            "SELECT owner = current_user failed on {tbl}"
        );
        assert_eq!(
            simple_rows(
                &u2,
                &format!("SELECT {pk}, owner FROM {tbl} WHERE current_user = owner")
            )
            .await,
            vec!["u|u2".to_owned()],
            "SELECT current_user = owner failed on {tbl}"
        );
        assert_eq!(
            ext_row_strings(
                &u2,
                &format!("SELECT {pk}, owner FROM {tbl} WHERE owner = current_user"),
                2
            )
            .await,
            vec!["u|u2".to_owned()],
            "extended SELECT owner = current_user failed on {tbl}"
        );

        let updated = simple_affected(
            &u2,
            &format!("UPDATE {tbl} SET note = current_user WHERE owner = current_user"),
        )
        .await;
        assert_eq!(updated, 1, "UPDATE affected wrong count on {tbl}");
        assert_eq!(
            simple_rows(&u2, &format!("SELECT {pk}, note FROM {tbl} ORDER BY {pk}")).await,
            vec!["n|superuser row".to_owned(), "u|u2".to_owned()],
            "UPDATE mutated wrong row on {tbl}"
        );

        let deleted = simple_affected(
            &u2,
            &format!("DELETE FROM {tbl} WHERE owner = current_user"),
        )
        .await;
        assert_eq!(deleted, 1, "DELETE affected wrong count on {tbl}");
        assert_eq!(
            simple_rows(su, &format!("SELECT {pk}, owner FROM {tbl} ORDER BY {pk}")).await,
            vec!["n|nodedb".to_owned()],
            "superuser row must survive u2 DELETE on {tbl}"
        );
    }

    drop(u2);
    u2_conn.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn database_switching_plan_cache_and_quoted_user_column_behave_accurately() {
    let server = TestServer::start_password().await;
    let su = &server.client;

    exec_sql(su, &format!("CREATE USER u2 WITH PASSWORD '{U2_PASS}'")).await;
    exec_sql(su, "CREATE DATABASE d2").await;
    exec_sql(su, "GRANT CONNECT ON DATABASE d2 TO u2").await;

    // Warm default-database cache repeatedly before switching.
    for _ in 0..3 {
        assert_eq!(
            simple_one(su, "SELECT current_catalog, current_database()").await,
            "default|default"
        );
        assert_eq!(
            ext_row_strings(su, "SELECT current_catalog, current_database()", 2).await,
            vec!["default|default".to_owned()]
        );
    }

    // USE DATABASE d2 updates current_catalog and current_database() immediately (simple + extended).
    exec_sql(su, "USE DATABASE d2").await;
    assert_eq!(
        simple_one(su, "SELECT current_catalog, current_database()").await,
        "d2|d2"
    );
    assert_eq!(
        ext_row_strings(su, "SELECT current_catalog, current_database()", 2).await,
        vec!["d2|d2".to_owned()]
    );
    exec_sql(su, "CREATE COLLECTION only_in_d2 (id TEXT PRIMARY KEY)").await;

    // Switching back to default returns default immediately.
    exec_sql(su, "USE DATABASE default").await;
    assert_eq!(
        simple_one(su, "SELECT current_catalog, current_database()").await,
        "default|default"
    );
    assert!(
        su.simple_query("SELECT count(*) FROM only_in_d2")
            .await
            .is_err(),
        "only_in_d2 must not exist in default"
    );

    // Direct connection to d2 as superuser and as non-superuser u2.
    let (su_d2, su_d2_conn) = server
        .connect_as_database("nodedb", "nodedb", "d2")
        .await
        .expect("connect su to d2");
    assert_eq!(
        simple_one(
            &su_d2,
            "SELECT current_user, current_catalog, current_database()"
        )
        .await,
        "nodedb|d2|d2"
    );
    drop(su_d2);
    su_d2_conn.abort();

    let (u2_d2, u2_d2_conn) = server
        .connect_as_database("u2", U2_PASS, "d2")
        .await
        .expect("connect u2 to d2");
    assert_eq!(
        simple_one(
            &u2_d2,
            "SELECT current_user, current_catalog, current_database()"
        )
        .await,
        "u2|d2|d2"
    );
    assert_eq!(
        ext_row_strings(
            &u2_d2,
            "SELECT current_user, current_catalog, current_database()",
            3
        )
        .await,
        vec!["u2|d2|d2".to_owned()]
    );
    drop(u2_d2);
    u2_d2_conn.abort();

    // Quoted `"user"` column remains a column reference, distinct from bare `user`.
    exec_sql(
        su,
        "CREATE COLLECTION quoted_user_tbl (id TEXT PRIMARY KEY, \"user\" TEXT) WITH (engine='document_strict')",
    )
    .await;
    exec_sql(
        su,
        "INSERT INTO quoted_user_tbl (id, \"user\") VALUES ('r1', 'alice')",
    )
    .await;
    assert_eq!(
        simple_one(
            su,
            "SELECT \"user\", current_user FROM quoted_user_tbl WHERE id = 'r1'"
        )
        .await,
        "alice|nodedb"
    );
}
