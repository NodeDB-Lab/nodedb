// SPDX-License-Identifier: BUSL-1.1

//! Extended-query parameter binding for `IN ($1, $2, ...)` and `<op> ANY/ALL($1)`:
//! issue #476 regression suite.

use crate::harness::TestServer;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_postgres::Statement;
use tokio_postgres::types::{ToSql, Type};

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

async fn raw_extended_text(
    port: u16,
    sql: &str,
    param_oids: &[u32],
    params: &[Option<&str>],
) -> Result<Vec<Vec<Option<String>>>, String> {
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
    parse.extend_from_slice(&(param_oids.len() as i16).to_be_bytes());
    for oid in param_oids {
        parse.extend_from_slice(&oid.to_be_bytes());
    }

    let mut bind = vec![0u8, 0u8];
    bind.extend_from_slice(&1i16.to_be_bytes());
    bind.extend_from_slice(&0i16.to_be_bytes());
    bind.extend_from_slice(&(params.len() as i16).to_be_bytes());
    for p in params {
        match p {
            None => bind.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(s) => {
                bind.extend_from_slice(&(s.len() as i32).to_be_bytes());
                bind.extend_from_slice(s.as_bytes());
            }
        }
    }
    bind.extend_from_slice(&1i16.to_be_bytes());
    bind.extend_from_slice(&0i16.to_be_bytes());

    let mut batch = pg_msg(b'P', &parse);
    batch.extend_from_slice(&pg_msg(b'B', &bind));
    batch.extend_from_slice(&pg_msg(b'E', &[0, 0, 0, 0, 0]));
    batch.extend_from_slice(&pg_msg(b'S', &[]));
    stream.write_all(&batch).await.expect("send extended batch");

    let (mut rows, mut err) = (Vec::new(), None);
    loop {
        let (tag, body) = pg_read_msg(&mut stream).await;
        match tag {
            b'Z' => break,
            b'E' => {
                err.get_or_insert_with(|| String::from_utf8_lossy(&body).into_owned());
            }
            b'D' => {
                let cols = i16::from_be_bytes([body[0], body[1]]) as usize;
                let (mut pos, mut row) = (2usize, Vec::with_capacity(cols));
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
                rows.push(row);
            }
            _ => {}
        }
    }
    err.map_or(Ok(rows), Err)
}

async fn text_col(
    port: u16,
    sql: &str,
    param_oids: &[u32],
    params: &[Option<&str>],
) -> Vec<String> {
    raw_extended_text(port, sql, param_oids, params)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .into_iter()
        .map(|mut row| row.remove(0).expect("non-null first column"))
        .collect()
}

async fn query_i32(
    server: &TestServer,
    stmt: &Statement,
    params: &[&(dyn ToSql + Sync)],
) -> Vec<i32> {
    server
        .client
        .query(stmt, params)
        .await
        .expect("query must succeed")
        .iter()
        .map(|row| row.get::<_, i32>(0))
        .collect()
}

async fn assert_engine_in_and_any(server: &TestServer, table: &str) {
    let in_sql = format!("SELECT id FROM {table} WHERE id IN ($1, $2) ORDER BY id");
    let any_sql = format!("SELECT id FROM {table} WHERE id = ANY($1) ORDER BY id");

    let stmt_in = server.client.prepare(&in_sql).await.expect("prepare IN");
    assert_eq!(stmt_in.params(), &[Type::INT4, Type::INT4], "{table}");
    assert_eq!(
        query_i32(server, &stmt_in, &[&1i32, &3i32]).await,
        vec![1, 3]
    );

    let stmt_in64 = server
        .client
        .prepare_typed(&in_sql, &[Type::INT8, Type::INT8])
        .await
        .expect("prepare_typed IN i64");
    assert_eq!(
        query_i32(server, &stmt_in64, &[&1i64, &3i64]).await,
        vec![1, 3]
    );

    let stmt_any = server.client.prepare(&any_sql).await.expect("prepare ANY");
    assert_eq!(stmt_any.params(), &[Type::INT4_ARRAY], "{table}");
    let ids_i32 = vec![1i32, 3i32];
    assert_eq!(query_i32(server, &stmt_any, &[&ids_i32]).await, vec![1, 3]);
    let empty_i32: Vec<i32> = Vec::new();
    assert!(query_i32(server, &stmt_any, &[&empty_i32]).await.is_empty());

    let stmt_any64 = server
        .client
        .prepare_typed(&any_sql, &[Type::INT8_ARRAY])
        .await
        .expect("prepare_typed ANY i64");
    let ids_i64 = vec![1i64, 3i64];
    assert_eq!(
        query_i32(server, &stmt_any64, &[&ids_i64]).await,
        vec![1, 3]
    );

    let lit_sql = format!("SELECT id FROM {table} WHERE id = ANY(ARRAY[1, 3]) ORDER BY id");
    let stmt_lit = server
        .client
        .prepare(&lit_sql)
        .await
        .expect("prepare lit ANY");
    assert_eq!(query_i32(server, &stmt_lit, &[]).await, vec![1, 3]);

    assert_eq!(
        text_col(server.pg_port, &in_sql, &[], &[Some("1"), Some("3")]).await,
        vec!["1", "3"],
        "{table}: text IN"
    );
    for oids in [&[][..], &[1007u32][..]] {
        assert_eq!(
            text_col(server.pg_port, &any_sql, oids, &[Some("{1,3}")]).await,
            vec!["1", "3"],
            "{table}: text ANY oids={oids:?}"
        );
        assert!(
            text_col(server.pg_port, &any_sql, oids, &[Some("{}")])
                .await
                .is_empty()
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn issue_476_in_and_any_across_all_engines() {
    let server = TestServer::start().await;

    for (table, ddl) in [
        ("p2", "CREATE TABLE p2 (id SERIAL PRIMARY KEY, age INTEGER)"),
        (
            "p2_strict",
            "CREATE COLLECTION p2_strict (id SERIAL PRIMARY KEY, age INTEGER) WITH (engine='document_strict')",
        ),
        (
            "p2_schemaless",
            "CREATE COLLECTION p2_schemaless (id SERIAL PRIMARY KEY, age INTEGER) WITH (engine='document_schemaless')",
        ),
    ] {
        server.exec(ddl).await.expect(table);
        server
            .exec(&format!(
                "INSERT INTO {table} (age) VALUES (10), (20), (30)"
            ))
            .await
            .expect(table);
        assert_engine_in_and_any(&server, table).await;
    }

    for (table, ddl) in [
        (
            "p2_col",
            "CREATE COLLECTION p2_col (id INT PRIMARY KEY, age INTEGER) WITH (engine='columnar')",
        ),
        (
            "p2_kv",
            "CREATE COLLECTION p2_kv (id INT PRIMARY KEY, age INTEGER) WITH (engine='kv')",
        ),
    ] {
        server.exec(ddl).await.expect(table);
        server
            .exec(&format!(
                "INSERT INTO {table} (id, age) VALUES (1, 10), (2, 20), (3, 30)"
            ))
            .await
            .expect(table);
        assert_engine_in_and_any(&server, table).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn any_and_all_text_arrays_and_quantified_operators() {
    let server = TestServer::start().await;
    server
        .exec("CREATE TABLE items476 (id TEXT PRIMARY KEY, score INT)")
        .await
        .expect("create items476");
    server
        .exec("INSERT INTO items476 (id, score) VALUES ('a,b', 10), ('c\"d', 20), ('plain', 30)")
        .await
        .expect("insert items476");

    let text_sql = "SELECT id FROM items476 WHERE id = ANY($1) ORDER BY id";
    let stmt_txt = server
        .client
        .prepare(text_sql)
        .await
        .expect("prepare text ANY");
    assert_eq!(stmt_txt.params(), &[Type::TEXT_ARRAY]);
    let wanted: Vec<String> = vec!["a,b".into(), "c\"d".into()];
    let got: Vec<String> = server
        .client
        .query(&stmt_txt, &[&wanted])
        .await
        .expect("query Vec<String>")
        .iter()
        .map(|r| r.get::<_, String>(0))
        .collect();
    assert_eq!(got, vec!["a,b", "c\"d"]);

    assert_eq!(
        text_col(server.pg_port, text_sql, &[], &[Some(r#"{"a,b","c\"d"}"#)]).await,
        vec!["a,b", "c\"d"]
    );

    let ne_any = server
        .client
        .prepare("SELECT score FROM items476 WHERE score <> ANY($1) ORDER BY score")
        .await
        .expect("prepare <> ANY");
    assert_eq!(ne_any.params(), &[Type::INT4_ARRAY]);
    assert_eq!(
        query_i32(&server, &ne_any, &[&vec![10i32]]).await,
        vec![20, 30]
    );

    let lt_any = server
        .client
        .prepare("SELECT score FROM items476 WHERE score < ANY($1) ORDER BY score")
        .await
        .expect("prepare < ANY");
    assert_eq!(query_i32(&server, &lt_any, &[&vec![20i32]]).await, vec![10]);

    let ne_all = server
        .client
        .prepare("SELECT score FROM items476 WHERE score <> ALL($1) ORDER BY score")
        .await
        .expect("prepare <> ALL");
    assert_eq!(
        query_i32(&server, &ne_all, &[&vec![10i32, 30i32]]).await,
        vec![20]
    );

    let eq_all = server
        .client
        .prepare("SELECT score FROM items476 WHERE score = ALL($1) ORDER BY score")
        .await
        .expect("prepare = ALL");
    let empty: Vec<i32> = Vec::new();
    assert_eq!(
        query_i32(&server, &eq_all, &[&empty]).await,
        vec![10, 20, 30]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn any_three_valued_null_semantics() {
    let server = TestServer::start().await;
    server
        .exec("CREATE TABLE p2_3vl (id SERIAL PRIMARY KEY, age INTEGER)")
        .await
        .expect("create p2_3vl");
    server
        .exec("INSERT INTO p2_3vl (age) VALUES (10), (20), (30)")
        .await
        .expect("insert p2_3vl");

    let with_null: Vec<Option<i32>> = vec![Some(1), None];
    let proj = server
        .client
        .prepare("SELECT id, (id = ANY($1)) AS hit FROM p2_3vl ORDER BY id")
        .await
        .expect("prepare projection = ANY($1)");
    assert_eq!(proj.params(), &[Type::INT4_ARRAY]);
    let proj_rows: Vec<(i32, Option<bool>)> = server
        .client
        .query(&proj, &[&with_null])
        .await
        .expect("query projection 3VL")
        .iter()
        .map(|r| (r.get::<_, i32>(0), r.get::<_, Option<bool>>(1)))
        .collect();
    assert_eq!(proj_rows, vec![(1, Some(true)), (2, None), (3, None)]);

    let not_any = server
        .client
        .prepare("SELECT id FROM p2_3vl WHERE NOT (id = ANY($1)) ORDER BY id")
        .await
        .expect("prepare NOT (id = ANY($1))");
    assert!(query_i32(&server, &not_any, &[&with_null]).await.is_empty());
    assert_eq!(
        query_i32(&server, &not_any, &[&vec![1i32]]).await,
        vec![2, 3]
    );

    let is_null_any = server
        .client
        .prepare("SELECT id FROM p2_3vl WHERE (id = ANY($1)) IS NULL ORDER BY id")
        .await
        .expect("prepare (id = ANY($1)) IS NULL");
    assert_eq!(
        query_i32(&server, &is_null_any, &[&with_null]).await,
        vec![2, 3]
    );

    assert_eq!(
        text_col(
            server.pg_port,
            "SELECT id FROM p2_3vl WHERE id = ANY($1) ORDER BY id",
            &[],
            &[Some("{1, NULL, 3}")],
        )
        .await,
        vec!["1", "3"]
    );
    assert!(
        text_col(
            server.pg_port,
            "SELECT id FROM p2_3vl WHERE NOT (id = ANY($1)) ORDER BY id",
            &[],
            &[Some("{1, NULL}")],
        )
        .await
        .is_empty()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dml_update_and_delete_with_in_and_any_params() {
    let server = TestServer::start().await;

    for (table, ddl, insert_sql) in [
        (
            "dml_strict",
            "CREATE COLLECTION dml_strict (id SERIAL PRIMARY KEY, age INTEGER) WITH (engine='document_strict')",
            "INSERT INTO dml_strict (age) VALUES (10), (20), (30)",
        ),
        (
            "dml_sch",
            "CREATE COLLECTION dml_sch (id SERIAL PRIMARY KEY, age INTEGER) WITH (engine='document_schemaless')",
            "INSERT INTO dml_sch (age) VALUES (10), (20), (30)",
        ),
        (
            "dml_col",
            "CREATE COLLECTION dml_col (id INT PRIMARY KEY, age INTEGER) WITH (engine='columnar')",
            "INSERT INTO dml_col (id, age) VALUES (1, 10), (2, 20), (3, 30)",
        ),
        (
            "dml_kv",
            "CREATE COLLECTION dml_kv (id INT PRIMARY KEY, age INTEGER) WITH (engine='kv')",
            "INSERT INTO dml_kv (id, age) VALUES (1, 10), (2, 20), (3, 30)",
        ),
    ] {
        server.exec(ddl).await.expect(table);
        server.exec(insert_sql).await.expect(table);

        let upd = server
            .client
            .prepare(&format!("UPDATE {table} SET age = 99 WHERE id = ANY($1)"))
            .await
            .expect("prepare UPDATE ANY");
        assert_eq!(upd.params(), &[Type::INT4_ARRAY], "{table}");
        let affected = server
            .client
            .execute(&upd, &[&vec![1i32, 3i32]])
            .await
            .expect("UPDATE ANY");
        assert_eq!(affected, 2, "{table}: UPDATE ANY count");

        let ages: Vec<(i32, i32)> = server
            .client
            .query(&format!("SELECT id, age FROM {table} ORDER BY id"), &[])
            .await
            .expect("select after update")
            .iter()
            .map(|r| (r.get::<_, i32>(0), r.get::<_, i32>(1)))
            .collect();
        assert_eq!(ages, vec![(1, 99), (2, 20), (3, 99)], "{table}");

        let del_any = server
            .client
            .prepare(&format!("DELETE FROM {table} WHERE id = ANY($1)"))
            .await
            .expect("prepare DELETE ANY");
        assert_eq!(
            server
                .client
                .execute(&del_any, &[&vec![1i32]])
                .await
                .expect("DELETE ANY"),
            1
        );

        let del_in = server
            .client
            .prepare(&format!("DELETE FROM {table} WHERE id IN ($1, $2)"))
            .await
            .expect("prepare DELETE IN");
        assert_eq!(
            server
                .client
                .execute(&del_in, &[&2i32, &3i32])
                .await
                .expect("DELETE IN"),
            2
        );

        let remaining = server
            .client
            .query(&format!("SELECT id FROM {table}"), &[])
            .await
            .expect("select remaining");
        assert!(remaining.is_empty(), "{table}: expected 0 rows left");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn schemaless_untyped_collection_text_array_param() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION loose476 WITH (engine='document_schemaless')")
        .await
        .expect("create loose476");
    server
        .exec(
            "INSERT INTO loose476 (id, tag, age) VALUES \
             ('u1', 'red', 10), ('u2', 'blue', 20), ('u3', 'green', 30)",
        )
        .await
        .expect("insert loose476");

    assert_eq!(
        text_col(
            server.pg_port,
            "SELECT id FROM loose476 WHERE tag = ANY($1) ORDER BY id",
            &[],
            &[Some("{red,green}")],
        )
        .await,
        vec!["u1", "u3"]
    );
    // Under #785 semantics, text values do not compare equal to stored integers
    // on schemaless fields — text array/scalar params match 0 rows for `age`.
    assert!(
        text_col(
            server.pg_port,
            "SELECT id FROM loose476 WHERE age = ANY($1) ORDER BY id",
            &[],
            &[Some("{10,30}")],
        )
        .await
        .is_empty()
    );
    assert!(
        text_col(
            server.pg_port,
            "SELECT id FROM loose476 WHERE age IN ($1, $2) ORDER BY id",
            &[],
            &[Some("10"), Some("30")],
        )
        .await
        .is_empty()
    );
    assert_eq!(
        text_col(
            server.pg_port,
            "SELECT id FROM loose476 WHERE age = ANY($1) ORDER BY id",
            &[tokio_postgres::types::Type::INT8_ARRAY.oid()],
            &[Some("{10,30}")],
        )
        .await,
        vec!["u1", "u3"]
    );
}
