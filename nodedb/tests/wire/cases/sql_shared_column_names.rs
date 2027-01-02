// SPDX-License-Identifier: BUSL-1.1

//! A subquery with two columns of one name keeps both values through each
//! relation around it, whatever its body is.

use crate::harness::TestServer;

async fn seeded() -> TestServer {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION sn_t (id INT PRIMARY KEY, g TEXT, n INT) WITH (engine='document_strict')",
        "CREATE COLLECTION sn_r (id INT PRIMARY KEY, rg TEXT) WITH (engine='document_strict')",
        "CREATE COLLECTION sn_s (sid INT PRIMARY KEY, sg TEXT) WITH (engine='document_strict')",
        "INSERT INTO sn_t (id, g, n) VALUES (1, 'x', 3)",
        "INSERT INTO sn_r (id, rg) VALUES (10, 'x')",
        "INSERT INTO sn_s (sid, sg) VALUES (5, 'x')",
    ] {
        server.exec(sql).await.expect(sql);
    }
    server
}

/// The entry before the star moves each position, so no key of the outer
/// relation is the key of the same column inside.
#[tokio::test]
async fn both_values_pass_through_an_outer_relation() {
    let server = seeded().await;
    let join = "FROM sn_t t JOIN sn_r r ON r.rg = t.g";
    let star = vec!["7", "1", "x", "3", "10", "x"];
    let pair = vec!["7", "1", "10"];
    for (body, expected) in [
        (format!("SELECT * {join}"), vec![star.clone()]),
        (
            format!("SELECT * {join} ORDER BY t.n LIMIT 5"),
            vec![star.clone()],
        ),
        (format!("SELECT DISTINCT * {join}"), vec![star.clone()]),
        (
            format!("SELECT * {join} UNION ALL SELECT * {join}"),
            vec![star.clone(), star.clone()],
        ),
        (format!("SELECT t.id, r.id {join}"), vec![pair.clone()]),
        (
            format!("SELECT t.id, r.id {join} UNION SELECT t.id, r.id {join}"),
            vec![pair.clone()],
        ),
        (
            format!("SELECT *, row_number() OVER (ORDER BY t.n) AS rn {join}"),
            vec![vec!["7", "1", "x", "3", "10", "x", "1"]],
        ),
    ] {
        let sql = format!("SELECT * FROM (SELECT 7 AS k, q.* FROM ({body}) q) p");
        let rows = server.query_rows(&sql).await.expect(&sql);
        assert_eq!(rows, expected, "{sql}");
        for sql in [sql, format!("SELECT * FROM ({body}) q")] {
            let described = server.client.prepare(&sql).await.expect(&sql);
            let names: Vec<&str> = described.columns().iter().map(|c| c.name()).collect();
            let shown = server.query_column_names(&sql).await.expect(&sql);
            assert_eq!(names, shown, "{sql}");
            server.client.query(&described, &[]).await.expect(&sql);
        }
    }
}

#[tokio::test]
async fn both_values_pass_through_a_join_side() {
    let server = seeded().await;
    let sql = "SELECT * FROM (SELECT s.sid, q.* FROM sn_s s \
               JOIN (SELECT * FROM sn_t t JOIN sn_r r ON r.rg = t.g) q ON q.g = s.sg) p";
    let rows = server.query_rows(sql).await.expect(sql);
    assert_eq!(rows, vec![vec!["5", "1", "x", "3", "10", "x"]]);
}

#[tokio::test]
async fn a_name_over_a_union_of_joins_reads_its_value() {
    let server = seeded().await;
    let join = "SELECT * FROM sn_t t JOIN sn_r r ON r.rg = t.g";
    let sql = format!("SELECT q.g, q.n FROM ({join} UNION ALL {join}) q");
    let rows = server.query_rows(&sql).await.expect(&sql);
    assert_eq!(rows, vec![vec!["x", "3"], vec!["x", "3"]]);
}

/// A renamed column beside a star keeps its name inside a set operation.
#[tokio::test]
async fn a_renamed_column_beside_a_star_reads_its_value_over_a_set_operation() {
    let server = seeded().await;
    let renamed = "SELECT *, n AS m FROM sn_t";
    let none = "SELECT *, n AS m FROM sn_t WHERE id = 99";
    for body in [
        format!("{renamed} UNION {renamed}"),
        format!("({renamed}) EXCEPT ({none})"),
        format!("({renamed}) INTERSECT ({renamed})"),
        format!("({renamed} UNION {renamed}) EXCEPT ({none})"),
        format!("{renamed} UNION {renamed} ORDER BY m LIMIT 5"),
    ] {
        let sql = format!("SELECT * FROM ({body}) q");
        let rows = server.query_rows(&sql).await.expect(&sql);
        assert_eq!(rows, vec![vec!["1", "x", "3", "3"]], "{sql}");
        let sql = format!("SELECT q.m FROM ({body}) q WHERE q.m = 3");
        let rows = server.query_rows(&sql).await.expect(&sql);
        assert_eq!(rows, vec![vec!["3"]], "{sql}");
        let sql = format!("SELECT a, d FROM ({body}) q(a, b, c, d)");
        let rows = server.query_rows(&sql).await.expect(&sql);
        assert_eq!(rows, vec![vec!["1", "3"]], "{sql}");
    }
}

/// An evaluated entry beside the renamed column does not take its value away,
/// and a grouped join reads its key by the bare name.
#[tokio::test]
async fn each_branch_of_a_set_operation_writes_its_column_names() {
    let server = seeded().await;
    let listed = "SELECT *, n AS m, n + 1 AS b FROM sn_t";
    let join = "FROM sn_t t JOIN sn_r r ON r.rg = t.g";
    let grouped = format!("SELECT r.rg, max(t.n) AS top {join} GROUP BY r.rg");
    let named = format!("SELECT t.id, t.g, t.n, r.id, r.rg {join}");
    for (sql, expected) in [
        (
            format!("SELECT * FROM ({listed} UNION {listed}) q"),
            vec!["1", "x", "3", "3", "4"],
        ),
        (
            format!("SELECT q.m, q.b FROM ({listed} UNION {listed}) q"),
            vec!["3", "4"],
        ),
        (
            format!("SELECT q.*, 1 AS z FROM ({listed} UNION {listed}) q"),
            vec!["1", "x", "3", "3", "4", "1"],
        ),
        (
            format!("SELECT q.rg, q.top FROM ({grouped} UNION {grouped}) q"),
            vec!["x", "3"],
        ),
        (
            format!("SELECT * {join} UNION {named}"),
            vec!["1", "x", "3", "10", "x"],
        ),
    ] {
        let rows = server.query_rows(&sql).await.expect(&sql);
        assert_eq!(rows, vec![expected], "{sql}");
    }
}

/// Rows of a key-value collection compare equal whether a branch lists its
/// columns or reads them with a star.
#[tokio::test]
async fn a_star_over_a_key_value_join_pairs_with_a_list() {
    let server = seeded().await;
    for sql in [
        "CREATE COLLECTION sn_k (id INT PRIMARY KEY, g TEXT) WITH (engine='kv')",
        "INSERT INTO sn_k (id, g) VALUES (1, 'x')",
    ] {
        server.exec(sql).await.expect(sql);
    }
    let join = "FROM sn_k k JOIN sn_s s ON s.sg = k.g";
    let sql = format!("SELECT * {join} UNION SELECT k.id, k.g, s.sid, s.sg {join}");
    let rows = server.query_rows(&sql).await.expect(&sql);
    assert_eq!(rows, vec![vec!["1", "x", "5", "x"]]);
}

/// A field of a schemaless document can have a dot in its name. The star over
/// a join shows it beside the fields of its relation, on both query routes.
#[tokio::test]
async fn a_star_over_a_join_shows_a_field_with_a_dot() {
    let server = seeded().await;
    server.exec("CREATE COLLECTION sn_d").await.expect("create");
    let insert = "INSERT INTO sn_d (id, \"a.b\", k) VALUES ('1', 'dot', 'x')";
    server.exec(insert).await.expect(insert);
    let sql = "SELECT * FROM sn_d d JOIN sn_s s ON s.sg = d.k";
    let columns = server.query_column_names(sql).await.expect(sql);
    let rows = server.query_rows(sql).await.expect(sql);
    assert_eq!(columns, ["id", "k", "a.b", "sid", "sg"]);
    assert_eq!(rows, vec![vec!["1", "x", "dot", "5", "x"]]);
    let prepared = server.client.query(sql, &[]).await.expect(sql);
    let names: Vec<&str> = prepared[0].columns().iter().map(|c| c.name()).collect();
    assert_eq!(names, ["id", "k", "a.b", "sid", "sg"]);
    assert_eq!(prepared[0].get::<_, &str>(2), "dot");
}

/// A body with a `WITH` or a derived table of its own, over a join, writes
/// each column under its output name. `SELECT q.*` beside a column reads it
/// by that name.
#[tokio::test]
async fn a_body_with_its_own_relations_over_a_join_keeps_its_values() {
    let server = seeded().await;
    for engine in ["document_strict", "columnar", "document_schemaless"] {
        let t = format!("sn_n_{engine}");
        for sql in [
            format!(
                "CREATE COLLECTION {t} (id INT PRIMARY KEY, g TEXT, n INT) WITH (engine='{engine}')"
            ),
            format!("INSERT INTO {t} (id, g, n) VALUES (1, 'x', 3)"),
        ] {
            server.exec(&sql).await.expect(&sql);
        }
        let inner = format!("(SELECT * FROM {t}) t");
        for (body, expected) in [
            (
                format!(
                    "SELECT t.id, upper(t.g) AS m FROM {inner} \
                     WHERE EXISTS (SELECT 1 FROM sn_r r WHERE r.rg = t.g)"
                ),
                vec!["1", "X", "7"],
            ),
            (
                format!(
                    "SELECT t.id, t.n + 1 AS m FROM {inner} \
                     WHERE t.n > (SELECT count(*) FROM sn_r)"
                ),
                vec!["1", "4", "7"],
            ),
            (
                format!(
                    "WITH a AS (SELECT id, g FROM {t}), b AS (SELECT id, rg FROM sn_r) \
                     SELECT a.g, b.id FROM a JOIN b ON a.g = b.rg"
                ),
                vec!["x", "10", "7"],
            ),
            (
                format!(
                    "WITH a AS (SELECT id, g FROM {t}), b AS (SELECT id, rg FROM sn_r) \
                     SELECT a.id, b.id FROM a JOIN b ON a.g = b.rg"
                ),
                vec!["1", "10", "7"],
            ),
        ] {
            let sql = format!("SELECT q.*, 7 AS z FROM ({body}) q");
            let rows = server.query_rows(&sql).await.expect(&sql);
            assert_eq!(rows, vec![expected], "{engine}: {sql}");
        }
    }
}

/// The middle relation of three joined ones keeps its columns when the star
/// over them is one side of another join. Its undeclared names are ambiguous
/// until the body names them.
#[tokio::test]
async fn each_relation_of_a_schemaless_chain_reaches_an_outer_join() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION ch_t",
        "CREATE COLLECTION ch_r",
        "CREATE COLLECTION ch_s",
        "INSERT INTO ch_t (id, g) VALUES ('1', 'x')",
        "INSERT INTO ch_r (rid, rg, name) VALUES ('10', 'x', 'mid')",
        "INSERT INTO ch_s (sid, sg, w) VALUES ('5', 'x', 'last')",
    ] {
        server.exec(sql).await.expect(sql);
    }
    let chain = "SELECT * FROM ch_t t JOIN ch_r r ON r.rg = t.g JOIN ch_s s ON s.sg = t.g";
    let sql = format!("SELECT q.* FROM ({chain}) q CROSS JOIN ch_r z");
    let rows = server.query_rows(&sql).await.expect(&sql);
    assert_eq!(rows.len(), 1, "{sql}: {rows:?}");
    for value in ["x", "mid", "last"] {
        assert!(rows[0].iter().any(|cell| cell == value), "{sql}: {rows:?}");
    }

    let sql = format!("SELECT q.name, z.rid FROM ({chain}) q CROSS JOIN ch_r z");
    let error = server.query_rows(&sql).await.expect_err(&sql);
    assert!(error.contains("42702"), "{sql}: {error}");

    let named = chain.replacen('*', "t.g, r.name, s.w", 1);
    let sql = format!("SELECT q.g, q.name, q.w, z.rid FROM ({named}) q CROSS JOIN ch_r z");
    assert_eq!(
        server.query_rows(&sql).await.expect(&sql),
        vec![vec!["x", "mid", "last", "10"]],
        "{sql}"
    );
}
