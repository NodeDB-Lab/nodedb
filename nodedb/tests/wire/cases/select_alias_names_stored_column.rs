// SPDX-License-Identifier: BUSL-1.1

//! An output name can be the name of a stored column. Each output column
//! holds the value of its own SELECT entry on every engine, in a plain read,
//! through a derived table, and in a set operation.

use crate::harness::TestServer;

async fn assert_each_name_reads_its_entry(engine: &str, key: &str) {
    let srv = TestServer::start().await;
    let c = format!("alias_{engine}");
    srv.exec(&format!(
        "CREATE COLLECTION {c} ({key} TEXT PRIMARY KEY, a TEXT, b TEXT) WITH (engine='{engine}')"
    ))
    .await
    .unwrap_or_else(|e| panic!("create {c}: {e}"));
    srv.exec(&format!(
        "INSERT INTO {c} ({key}, a, b) VALUES ('1', 'va', 'vb')"
    ))
    .await
    .unwrap_or_else(|e| panic!("insert into {c}: {e}"));

    let cases: [(&str, &[&[&str]]); 13] = [
        ("SELECT a AS b, b AS a FROM {c}", &[&["va", "vb"]]),
        ("SELECT a AS b FROM {c}", &[&["va"]]),
        (
            "SELECT u.b, u.a FROM (SELECT a AS b, b AS a FROM {c}) u",
            &[&["va", "vb"]],
        ),
        (
            "SELECT b AS a, a AS b FROM (SELECT a, b FROM {c}) u",
            &[&["vb", "va"]],
        ),
        (
            "WITH w AS (SELECT a AS b, b AS a FROM {c}) SELECT b, a FROM w",
            &[&["va", "vb"]],
        ),
        (
            "SELECT a AS x FROM {c} UNION ALL SELECT b FROM {c}",
            &[&["va"], &["vb"]],
        ),
        (
            "SELECT a AS x FROM {c} EXCEPT SELECT b FROM {c}",
            &[&["va"]],
        ),
        (
            "SELECT x FROM (SELECT a AS x FROM {c} UNION ALL SELECT b FROM {c}) u",
            &[&["va"], &["vb"]],
        ),
        ("SELECT a || b AS a, a AS z FROM {c}", &[&["vavb", "va"]]),
        (
            "SELECT a || b AS a, a AS z FROM {c} WHERE {key} = '1'",
            &[&["vavb", "va"]],
        ),
        (
            "SELECT a || b AS a, a || 'x' AS z FROM {c} WHERE {key} = '1'",
            &[&["vavb", "vax"]],
        ),
        (
            "SELECT a AS b, a || b AS a FROM {c} WHERE {key} = '1'",
            &[&["va", "vavb"]],
        ),
        (
            "SELECT b, a FROM (SELECT a AS b, a || b AS a FROM {c}) u",
            &[&["va", "vavb"]],
        ),
    ];
    for (template, want) in cases {
        let sql = template.replace("{c}", &c).replace("{key}", key);
        let mut got = srv
            .query_rows(&sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        got.sort();
        let mut want: Vec<Vec<String>> = want
            .iter()
            .map(|row| row.iter().map(|cell| (*cell).to_string()).collect())
            .collect();
        want.sort();
        assert_eq!(got, want, "{sql}");
    }
}

macro_rules! engine_test {
    ($name:ident, $engine:literal, $key:literal) => {
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $name() {
            assert_each_name_reads_its_entry($engine, $key).await;
        }
    };
}

engine_test!(strict_alias_reads_its_entry, "document_strict", "id");
engine_test!(
    schemaless_alias_reads_its_entry,
    "document_schemaless",
    "id"
);
engine_test!(columnar_alias_reads_its_entry, "columnar", "id");
engine_test!(kv_alias_reads_its_entry, "kv", "key");

/// The reads that a search index or an array answers shape their rows by the
/// same rule as a plain scan.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_alias_reads_its_entry_through_each_index_and_array() {
    let srv = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION al_sp (id TEXT PRIMARY KEY, a INT, b INT, loc GEOMETRY SPATIAL_INDEX) \
         WITH (engine='spatial')",
        "INSERT INTO al_sp (id, a, b, loc) VALUES ('1', 2, 20, ST_Point(1, 1))",
        "CREATE COLLECTION al_ts (ts TIMESTAMP TIME_KEY, a INT, b INT) WITH (engine='timeseries')",
        "INSERT INTO al_ts (ts, a, b) VALUES ('2024-01-01T00:00:00Z', 2, 20)",
        "CREATE COLLECTION al_ix (id TEXT PRIMARY KEY, a INT, b INT, t TEXT, emb VECTOR(3)) \
         WITH (engine='document_strict')",
        "INSERT INTO al_ix (id, a, b, t, emb) \
         VALUES ('1', 2, 20, 'hello world', ARRAY[1.0, 0.0, 0.0])",
        "CREATE VECTOR INDEX al_vec ON al_ix (emb) DIM 3 METRIC cosine",
        "CREATE FULLTEXT INDEX al_txt ON al_ix (t)",
        "CREATE INDEX al_a ON al_ix (a)",
        "CREATE ARRAY al_arr DIMS (x INT64 [0..3]) ATTRS (a INT64, b INT64) TILE_EXTENTS (4)",
        "INSERT INTO ARRAY al_arr COORDS (0) VALUES (2, 20)",
    ] {
        srv.exec(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    for from in [
        "al_sp WHERE ST_Intersects(loc, ST_Point(1, 1))",
        "al_ts",
        "al_ix ORDER BY vector_distance(emb, ARRAY[1.0, 0.0, 0.0]) LIMIT 1",
        "al_ix WHERE text_match(t, 'hello')",
        "al_ix WHERE a = 2",
        "ARRAY_SLICE('al_arr', '{x: [0, 3]}')",
    ] {
        for (list, want) in [
            ("a AS b, b AS a", ["2", "20"]),
            ("a AS b, a + b AS a", ["2", "22"]),
        ] {
            let sql = format!("SELECT {list} FROM {from}");
            let got = srv
                .query_rows(&sql)
                .await
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(got, vec![want.map(str::to_string).to_vec()], "{sql}");
        }
    }
}
