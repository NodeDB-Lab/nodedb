// SPDX-License-Identifier: BUSL-1.1

//! Operators over two columns of declared types, and the types window calls
//! announce.

use crate::harness::TestServer;

const ENGINES: [&str; 4] = ["document_strict", "document_schemaless", "columnar", "kv"];

async fn table(server: &TestServer, prefix: &str, engine: &str) -> String {
    let t = format!("{prefix}_{engine}");
    for sql in [
        format!(
            "CREATE COLLECTION {t} (id INT PRIMARY KEY, n INT, s TEXT, t TIMESTAMP, \
             z TIMESTAMPTZ, v DURATION, y BYTEA, j JSONB) WITH (engine='{engine}')"
        ),
        format!(
            "INSERT INTO {t} (id, n, s, t, z, v, y, j) VALUES \
             (1, 9, '1', '2024-01-01', '2024-01-02Z', '1 hour', '\\x01', '{{\"a\":1}}'), \
             (2, 3, '2', '2024-01-03', '2024-01-03Z', '1 day', '\\x02', '[1]')"
        ),
    ] {
        server.exec(&sql).await.expect(&sql);
    }
    t
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_operator_reads_both_declared_types() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let t = table(&server, "op", engine).await;
        for (item, expected) in [
            ("z - t", ["1 day", "00:00:00"]),
            ("t - z", ["-1 days", "00:00:00"]),
            ("t + v", ["2024-01-01 01:00:00", "2024-01-04 00:00:00"]),
            ("t - v", ["2023-12-31 23:00:00", "2024-01-02 00:00:00"]),
            ("y || s", ["\\x011", "\\x022"]),
        ] {
            let sql = format!("SELECT {item} FROM {t} ORDER BY id");
            let rows = server.query_text(&sql).await.expect(&sql);
            assert_eq!(rows, expected, "{engine}: {sql}");
        }
        let sql = format!("SELECT j || '{{\"b\":2}}'::jsonb FROM {t} WHERE id = 1");
        let rows = server.query_text(&sql).await.expect(&sql);
        assert_eq!(rows, ["{\"a\":1,\"b\":2}"], "{engine}: {sql}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn columns_of_unlike_types_are_refused() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let t = table(&server, "un", engine).await;
        for (sql, code) in [
            (
                format!("SELECT n FROM {t} UNION ALL SELECT s FROM {t}"),
                "42804",
            ),
            (
                format!("SELECT id FROM {t} WHERE n IN (SELECT s FROM {t})"),
                "42883",
            ),
            (
                format!("SELECT id FROM {t} WHERE n <> ALL (SELECT s FROM {t})"),
                "42883",
            ),
        ] {
            let error = server.exec(&sql).await.expect_err(&sql);
            assert!(error.contains(code), "{engine}: {sql}: {error}");
        }
        let sql = format!("SELECT n FROM {t} UNION ALL SELECT NULL");
        assert_eq!(
            server.query_text(&sql).await.expect(&sql).len(),
            3,
            "{engine}: a bare NULL matches every type"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sort_expression_reads_the_stored_column() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let t = table(&server, "so", engine).await;
        let sql = format!("SELECT id AS n FROM {t} ORDER BY n + 0");
        let rows = server.query_text(&sql).await.expect(&sql);
        assert_eq!(rows, ["2", "1"], "{engine}: {sql}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_window_call_announces_its_type() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let t = table(&server, "wt", engine).await;
        for (call, ty) in [
            ("row_number() OVER (ORDER BY id)", "int8"),
            ("ntile(2) OVER (ORDER BY id)", "int4"),
            ("percent_rank() OVER (ORDER BY id)", "float8"),
            ("sum(n) OVER ()", "int8"),
            ("lag(t) OVER (ORDER BY id)", "timestamp"),
            ("first_value(n) OVER (ORDER BY id)", "int4"),
            ("row_number() OVER (ORDER BY id) + 1", "int8"),
        ] {
            let sql = format!("SELECT {call} AS w FROM {t}");
            let statement = server.client.prepare(&sql).await.expect(&sql);
            assert_eq!(statement.columns()[0].type_().name(), ty, "{engine}: {sql}");
            let rows = server.client.query(&sql, &[]).await.expect(&sql);
            assert_eq!(rows.len(), 2, "{engine}: {sql}");
        }
        let sql = format!("SELECT row_number() OVER (ORDER BY id) AS w FROM {t} ORDER BY id");
        let numbers: Vec<i64> = server
            .client
            .query(&sql, &[])
            .await
            .expect(&sql)
            .iter()
            .map(|row| row.get(0))
            .collect();
        assert_eq!(numbers, [1, 2], "{engine}: binary row numbers");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_date_is_a_day() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let t = table(&server, "da", engine).await;
        let update = format!("UPDATE {t} SET t = '2024-01-01 10:30:00' WHERE id = 1");
        server.exec(&update).await.expect(&update);
        for (item, expected) in [
            ("t::date", "2024-01-01"),
            ("t::date + 1", "2024-01-02"),
            ("1 + t::date", "2024-01-02"),
            ("t::date - 1", "2023-12-31"),
            ("z::date - t::date", "1"),
            ("t::date + INTERVAL '1 hour'", "2024-01-01 01:00:00"),
            ("t - DATE '2024-01-01'", "10:30:00"),
        ] {
            let sql = format!("SELECT {item} FROM {t} WHERE id = 1");
            let rows = server.query_text(&sql).await.expect(&sql);
            assert_eq!(rows, [expected], "{engine}: {sql}");
        }
        for sql in [
            format!("SELECT id FROM {t} WHERE t::date = '2024-01-01'"),
            format!("SELECT count(*) FROM {t} WHERE t::date = DATE '2024-01-01' GROUP BY t::date"),
        ] {
            let rows = server.query_text(&sql).await.expect(&sql);
            assert_eq!(rows, ["1"], "{engine}: {sql}");
        }
    }
    for (sql, expected) in [
        ("SELECT DATE '2024-01-03' - DATE '2024-01-01'", "2"),
        ("SELECT DATE '2024-02-28' + 2", "2024-03-01"),
        (
            "SELECT DATE '2024-01-01' + INTERVAL '1 day'",
            "2024-01-02T00:00:00.000000Z",
        ),
    ] {
        assert_eq!(
            server.query_text(sql).await.expect(sql),
            [expected],
            "{sql}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_function_call_announces_the_type_it_returns() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let t = table(&server, "ft", engine).await;
        for (item, ty, expected) in [
            ("length(s)", "int8", "1"),
            ("EXTRACT(year FROM t)", "int8", "2024"),
            ("EXTRACT(quarter FROM z)", "int8", "1"),
            ("date_trunc('month', t)", "timestamp", "2024-01-01 00:00:00"),
            ("j ? 'a'", "bool", "t"),
            ("j -> 'a'", "text", "1"),
            ("concat(s, n, TRUE, NULL)", "text", "19t"),
        ] {
            let sql = format!("SELECT {item} AS v FROM {t} WHERE id = 1");
            let statement = server.client.prepare(&sql).await.expect(&sql);
            assert_eq!(statement.columns()[0].type_().name(), ty, "{engine}: {sql}");
            let rows = server.query_text(&sql).await.expect(&sql);
            assert_eq!(rows, [expected], "{engine}: {sql}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn comma_items_join_as_written() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let t = table(&server, "cj", engine).await;
        for (sql, expected) in [
            (
                format!("SELECT a.id FROM {t} a, {t} b WHERE a.id = b.id ORDER BY 1"),
                vec!["1", "2"],
            ),
            (format!("SELECT count(*) FROM {t} a, {t} b"), vec!["4"]),
            (
                format!(
                    "SELECT c.n FROM {t} a, {t} b, {t} c \
                     WHERE a.id = b.id AND c.id = b.id AND a.n > 5"
                ),
                vec!["9"],
            ),
            (
                format!(
                    "SELECT a.id FROM {t} a, {t} b LEFT JOIN {t} c ON c.id = b.id + 1 \
                     WHERE a.id = b.id AND c.id IS NULL"
                ),
                vec!["2"],
            ),
        ] {
            let rows = server.query_text(&sql).await.expect(&sql);
            assert_eq!(rows, expected, "{engine}: {sql}");
        }
    }
}
