// SPDX-License-Identifier: BUSL-1.1

//! Wire regression coverage for issue #578:
//! `ts_headline` argument normalization across all four PostgreSQL overloads
//! (`(doc, query)`, `(doc, query, options)`, `(config, doc, query)`, and
//! `(config, doc, query, options)`), `::regconfig` elision, config validation
//! and stemming vs `simple`, all formatting/windowing/fragment options, and
//! NULL propagation.

use tokio_postgres::SimpleQueryMessage;

use crate::harness::TestServer;

async fn single_cell(srv: &TestServer, sql: &str) -> Option<String> {
    let msgs = srv
        .client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("query failed: {e:?}\nquery: {sql}"));
    for msg in msgs {
        if let SimpleQueryMessage::Row(row) = msg {
            return row.get(0).map(str::to_string);
        }
    }
    panic!("expected single row for `{sql}`");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ts_headline_overloads_options_config_stemming_and_nulls_578() {
    let srv = TestServer::start().await;

    // 1. Repro forms from #578 (config-first 3-arg, 4-arg, ::regconfig, doc-first options).
    assert_eq!(
        single_cell(
            &srv,
            "SELECT ts_headline('english', 'The quick brown fox jumps over the lazy dog', to_tsquery('english', 'fox'))"
        )
        .await
        .as_deref(),
        Some("The quick brown <b>fox</b> jumps over the lazy dog")
    );
    assert_eq!(
        single_cell(
            &srv,
            "SELECT ts_headline('english', 'The quick brown fox', 'fox')"
        )
        .await
        .as_deref(),
        Some("The quick brown <b>fox</b>")
    );
    assert_eq!(
        single_cell(
            &srv,
            "SELECT ts_headline('english', 'The quick brown fox jumps', to_tsquery('fox'), 'StartSel=<<, StopSel=>>')"
        )
        .await
        .as_deref(),
        Some("The quick brown <<fox>> jumps")
    );
    assert_eq!(
        single_cell(
            &srv,
            "SELECT ts_headline('The quick brown fox', 'fox', 'StartSel=[, StopSel=]')"
        )
        .await
        .as_deref(),
        Some("The quick brown [fox]")
    );
    assert_eq!(
        single_cell(
            &srv,
            "SELECT ts_headline('The quick brown fox', to_tsquery('fox'), 'StartSel=''{'', StopSel=''}''')"
        )
        .await
        .as_deref(),
        Some("The quick brown {fox}")
    );

    // 2. Stemming under `english` vs exact matching under `simple` / `pg_catalog.simple`.
    assert_eq!(
        single_cell(
            &srv,
            "SELECT ts_headline('english', 'The hounds are running quickly', to_tsquery('english', 'runs'))"
        )
        .await
        .as_deref(),
        Some("The hounds are <b>running</b> quickly")
    );
    assert_eq!(
        single_cell(
            &srv,
            "SELECT ts_headline('pg_catalog.simple', 'The hounds are running quickly', 'runs')"
        )
        .await
        .as_deref(),
        Some("The hounds are running quickly")
    );

    // 3. Windowing, HighlightAll, and MaxFragments + FragmentDelimiter.
    let long_doc = "alpha one two three four five six seven eight nine ten eleven twelve alpha end";
    let frag = single_cell(
        &srv,
        &format!(
            "SELECT ts_headline('english', '{long_doc}', to_tsquery('alpha'), \
             'MinWords=2, MaxWords=4, ShortWord=3, MaxFragments=2, FragmentDelimiter='' | '', startsel=[, stopsel=]')"
        ),
    )
    .await
    .expect("fragment headline");
    assert!(
        frag.contains("[alpha]"),
        "expected highlighted match in `{frag}`"
    );
    assert!(
        frag.contains(" | "),
        "expected custom fragment delimiter in `{frag}`"
    );

    let all = single_cell(
        &srv,
        &format!(
            "SELECT ts_headline('{long_doc}', 'alpha', \
             'MinWords=2, MaxWords=3, HighlightAll=true, StartSel=<<, StopSel=>>')"
        ),
    )
    .await
    .expect("HighlightAll headline");
    assert_eq!(
        all,
        "<<alpha>> one two three four five six seven eight nine ten eleven twelve <<alpha>> end"
    );

    // 4. Table-backed columns with ::regconfig and ::pg_catalog.regconfig casts.
    srv.exec("CREATE COLLECTION articles (id TEXT PRIMARY KEY, body TEXT) WITH (engine='document_strict')")
        .await
        .expect("create articles");
    srv.exec(
        "INSERT INTO articles (id, body) VALUES \
         ('a1', 'Fast brown fox leaps'), \
         ('a2', 'Quiet foxes running home')",
    )
    .await
    .expect("insert articles");

    let rows = srv
        .query_rows(
            "SELECT id, \
             ts_headline('english'::regconfig, body, to_tsquery('fox')), \
             ts_headline('pg_catalog.english'::pg_catalog.regconfig, body, 'run', 'StartSel=<<, StopSel=>>') \
             FROM articles ORDER BY id",
        )
        .await
        .expect("table ts_headline");
    assert_eq!(
        rows,
        vec![
            vec![
                "a1".to_string(),
                "Fast brown <b>fox</b> leaps".to_string(),
                "Fast brown fox leaps".to_string(),
            ],
            vec![
                "a2".to_string(),
                "Quiet <b>foxes</b> running home".to_string(),
                "Quiet foxes <<running>> home".to_string(),
            ],
        ]
    );

    // 5. Explicit NULL propagation across every argument slot.
    for sql in [
        "SELECT ts_headline(NULL::text, 'fox')",
        "SELECT ts_headline('The quick fox', NULL::text)",
        "SELECT ts_headline('The quick fox', 'fox', NULL::text)",
        "SELECT ts_headline(NULL::regconfig, 'The quick fox', 'fox')",
        "SELECT ts_headline('english', 'The quick fox', 'fox', NULL)",
    ] {
        assert_eq!(
            single_cell(&srv, sql).await,
            None,
            "expected NULL for `{sql}`"
        );
    }

    // 6. Invalid configuration names and invalid options must error.
    for bad_sql in [
        "SELECT ts_headline('nonexistent_cfg'::regconfig, 'The quick fox', 'fox')",
        "SELECT ts_headline('nonexistent_cfg', 'The quick fox', to_tsquery('fox'))",
        "SELECT ts_headline('The quick fox', 'fox', 'NoSuchOpt=1')",
        "SELECT ts_headline('The quick fox', 'fox', 'MinWords=10, MaxWords=5')",
        "SELECT ts_headline('The quick fox', 'fox', 'MaxWords=0, MinWords=1')",
    ] {
        let err = srv.exec(bad_sql).await.expect_err(bad_sql);
        assert!(!err.is_empty(), "expected error for `{bad_sql}`");
    }
}
