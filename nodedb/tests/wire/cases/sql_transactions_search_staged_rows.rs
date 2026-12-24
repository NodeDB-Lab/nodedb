// SPDX-License-Identifier: BUSL-1.1

//! A text, vector or hybrid search inside a transaction block reads the rows
//! the block staged, on every engine that carries a search index. Outside the
//! block, a derived table's evaluated item beside a star is readable by name
//! on every engine.

use crate::harness::TestServer;

/// Each engine a search index is built on, with the spatial engine's extra
/// geometry column.
const SEARCH_ENGINES: [(&str, &str, &str, &str); 5] = [
    ("columnar", "", "", ""),
    ("kv", "", "", ""),
    ("document_strict", "", "", ""),
    ("document_schemaless", "", "", ""),
    (
        "spatial",
        "g GEOMETRY SPATIAL_INDEX, ",
        "g, ",
        "ST_Point(1,1), ",
    ),
];

struct Fixture<'a> {
    server: &'a TestServer,
    coll: String,
    geom_cols: &'a str,
    geom_values: &'a str,
}

impl<'a> Fixture<'a> {
    async fn create(
        server: &'a TestServer,
        prefix: &str,
        (engine, geom_def, geom_cols, geom_values): (&str, &str, &'a str, &'a str),
    ) -> Self {
        let coll = format!("{prefix}_{engine}");
        for sql in [
            format!(
                "CREATE COLLECTION {coll} \
                 (id TEXT PRIMARY KEY, {geom_def}body TEXT, emb VECTOR(2)) \
                 WITH (engine = '{engine}')"
            ),
            format!("CREATE SEARCH INDEX {coll}_t ON {coll} FIELDS body ANALYZER 'standard'"),
            format!("CREATE VECTOR INDEX {coll}_v ON {coll} (emb) METRIC cosine DIM 2"),
        ] {
            server
                .exec(&sql)
                .await
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        Self {
            server,
            coll,
            geom_cols,
            geom_values,
        }
    }

    async fn insert(&self, id: &str, body: &str, emb: &str) {
        let (coll, cols, values) = (&self.coll, self.geom_cols, self.geom_values);
        self.exec(&format!(
            "INSERT INTO {coll} (id, {cols}body, emb) VALUES ('{id}', {values}'{body}', {emb})"
        ))
        .await;
    }

    async fn exec(&self, sql: &str) {
        self.server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    async fn rows(&self, sql: &str) -> Vec<Vec<String>> {
        self.server
            .query_rows(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
    }

    /// Every search shape returns exactly `red` for the word `red`, and ranks
    /// `ranked`, nearest to `[0.0, 1.0]` first. Each row is `(id, body)`.
    async fn assert_searches(&self, red: &[(&str, &str)], ranked: &[(&str, &str)]) {
        let coll = &self.coll;
        let pairs = |rows: &[(&str, &str)]| -> Vec<Vec<String>> {
            rows.iter()
                .map(|(id, body)| vec![id.to_string(), body.to_string()])
                .collect()
        };
        for filter in ["", " AND id <> 'zz'"] {
            let sql = format!("SELECT id, body FROM {coll} WHERE text_match(body, 'red'){filter}");
            let mut rows = self.rows(&sql).await;
            rows.sort();
            assert_eq!(rows, pairs(red), "{sql}");
        }
        for filter in ["", "WHERE id <> 'zz' "] {
            let sql = format!(
                "SELECT id, body FROM {coll} {filter}\
                 ORDER BY vector_distance(emb, ARRAY[0.0, 1.0]) LIMIT 5"
            );
            assert_eq!(self.rows(&sql).await, pairs(ranked), "{sql}");
        }
        let sql = format!("SELECT id, bm25_score(body, 'red') AS s FROM {coll}");
        let mut scored: Vec<String> = self
            .rows(&sql)
            .await
            .into_iter()
            .filter(|row| row[1].parse::<f64>().is_ok_and(|score| score > 0.0))
            .map(|row| row[0].clone())
            .collect();
        scored.sort();
        let red_ids: Vec<&str> = red.iter().map(|(id, _)| *id).collect();
        assert_eq!(scored, red_ids, "{sql}");
        let sql = format!(
            "SELECT id FROM {coll} ORDER BY rrf_score(\
             vector_distance(emb, ARRAY[0.0, 1.0]), bm25_score(body, 'red')) DESC LIMIT 5"
        );
        let mut fused: Vec<String> = self
            .rows(&sql)
            .await
            .into_iter()
            .map(|r| r[0].clone())
            .collect();
        fused.sort();
        let mut all: Vec<&str> = ranked.iter().map(|(id, _)| *id).collect();
        all.sort_unstable();
        assert_eq!(fused, all, "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_block_searches_its_own_staged_rows_on_every_engine() {
    let server = TestServer::start().await;
    for engine in SEARCH_ENGINES {
        let fx = Fixture::create(&server, "ssr", engine).await;
        fx.insert("a", "red fox", "[1.0, 0.0]").await;

        fx.exec("BEGIN").await;
        fx.insert("b", "red hen", "[0.0, 1.0]").await;
        let both = [("a", "red fox"), ("b", "red hen")];
        fx.assert_searches(&both, &[both[1], both[0]]).await;
        fx.exec("ROLLBACK").await;

        fx.exec("BEGIN").await;
        fx.exec(&format!(
            "UPDATE {} SET body = 'blue fox' WHERE id = 'a'",
            fx.coll
        ))
        .await;
        fx.assert_searches(&[], &[("a", "blue fox")]).await;
        fx.exec("ROLLBACK").await;

        fx.exec("BEGIN").await;
        fx.exec(&format!("DELETE FROM {} WHERE id = 'a'", fx.coll))
            .await;
        fx.assert_searches(&[], &[]).await;
        fx.insert("a", "red cat", "[0.5, 0.5]").await;
        fx.assert_searches(&[("a", "red cat")], &[("a", "red cat")])
            .await;
        fx.exec("ROLLBACK").await;

        fx.assert_searches(&[("a", "red fox")], &[("a", "red fox")])
            .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_block_searches_the_first_rows_of_an_empty_collection() {
    let server = TestServer::start().await;
    for engine in SEARCH_ENGINES {
        let fx = Fixture::create(&server, "sfr", engine).await;
        let row = [("b", "red hen")];
        fx.exec("BEGIN").await;
        fx.insert("b", "red hen", "[0.0, 1.0]").await;
        fx.assert_searches(&row, &row).await;
        fx.exec("COMMIT").await;
        fx.assert_searches(&row, &row).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_block_searches_rows_staged_after_it_added_a_column() {
    let server = TestServer::start().await;
    let fx = Fixture::create(&server, "sac", SEARCH_ENGINES[0]).await;
    fx.insert("a", "red fox", "[1.0, 0.0]").await;
    fx.exec("BEGIN").await;
    fx.exec(&format!(
        "ALTER COLLECTION {} ADD COLUMN extra TEXT",
        fx.coll
    ))
    .await;
    fx.insert("b", "red hen", "[0.0, 1.0]").await;
    let both = [("a", "red fox"), ("b", "red hen")];
    fx.assert_searches(&both, &[both[1], both[0]]).await;
    fx.exec("ROLLBACK").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_derived_item_beside_a_star_reads_by_name_on_every_engine() {
    let server = TestServer::start().await;
    for engine in [
        "document_strict",
        "document_schemaless",
        "columnar",
        "kv",
        "timeseries",
    ] {
        let t = format!("dis_{engine}");
        let (columns, names, stamp) = if engine == "timeseries" {
            (
                "ts TIMESTAMP TIME_KEY, id TEXT, v INT",
                "ts, id, v",
                "'2026-01-01T00:00:00Z', ",
            )
        } else {
            ("id TEXT PRIMARY KEY, v INT", "id, v", "")
        };
        for sql in [
            format!("CREATE COLLECTION {t} ({columns}) WITH (engine = '{engine}')"),
            format!("INSERT INTO {t} ({names}) VALUES ({stamp}'r1', 7)"),
        ] {
            server
                .exec(&sql)
                .await
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        let derived = format!("(SELECT *, v + 1 AS b FROM {t}) d");
        for (sql, expected) in [
            (format!("SELECT b FROM {derived}"), vec!["8"]),
            (format!("SELECT d.b, d.v FROM {derived}"), vec!["8", "7"]),
            (format!("SELECT b + 1 AS c FROM {derived}"), vec!["9"]),
            (format!("SELECT b FROM {derived} WHERE b = 8"), vec!["8"]),
            (format!("SELECT sum(b) AS s FROM {derived}"), vec!["8"]),
            (format!("SELECT b FROM {derived} ORDER BY b"), vec!["8"]),
            (
                format!("WITH d AS (SELECT *, v + 1 AS b FROM {t}) SELECT b FROM d"),
                vec!["8"],
            ),
            (
                format!("SELECT b FROM (SELECT * FROM {derived}) e"),
                vec!["8"],
            ),
        ] {
            let rows = server
                .query_rows(&sql)
                .await
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(rows, vec![expected], "{sql}");
        }
    }
}
