// SPDX-License-Identifier: BUSL-1.1

//! `SET <param> = E'...'` and `SET <param> = $$...$$` decode escape and
//! dollar-quoted string literals rather than storing raw quotes or prefixes.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn set_parameter_decodes_escape_and_dollar_quoted_strings() {
    let server = TestServer::start().await;

    server
        .exec(r"SET application_name = E'a\nb'")
        .await
        .expect("SET with escape string");
    let escaped = server
        .query_text("SHOW application_name")
        .await
        .expect("SHOW application_name after E'...'");
    assert_eq!(escaped, ["a\nb"]);

    server
        .exec("SET application_name = $$it's=ok$$")
        .await
        .expect("SET with dollar-quoted string");
    let dollar = server
        .query_text("SHOW application_name")
        .await
        .expect("SHOW application_name after $$...$$");
    assert_eq!(dollar, ["it's=ok"]);

    server
        .exec("SET application_name TO $tag$a=$$b$tag$")
        .await
        .expect("SET TO with tagged dollar-quoted string");
    let tagged = server
        .query_text("SHOW application_name")
        .await
        .expect("SHOW application_name after $tag$...$tag$");
    assert_eq!(tagged, ["a=$$b"]);
}

/// A driver sends a name list as `search_path`, and a comment beside a value
/// is no part of the value.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn set_parameter_reads_a_list_and_leaves_out_a_comment() {
    let server = TestServer::start().await;
    for (sql, name, value) in [
        (
            "SET search_path = \"$user\", public",
            "search_path",
            "\"$user\", public",
        ),
        ("SET search_path = 'a', 'b'", "search_path", "a, b"),
        (
            "SET application_name = 'x' /* c */",
            "application_name",
            "x",
        ),
        (
            "SET application_name = 'y' -- it's a comment",
            "application_name",
            "y",
        ),
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        let shown = server.query_text(&format!("SHOW {name}")).await;
        assert_eq!(shown.expect("SHOW"), [value], "{sql}");
        server
            .client
            .execute(sql, &[])
            .await
            .unwrap_or_else(|e| panic!("extended {sql}: {e}"));
        let shown = server.query_text(&format!("SHOW {name}")).await;
        assert_eq!(shown.expect("SHOW"), [value], "extended {sql}");
    }
}

/// Comment marks inside a dollar-quoted string are text, in every statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dollar_quoted_string_keeps_its_comment_marks() {
    let server = TestServer::start().await;
    for (sql, value) in [
        ("SELECT $$ /* $$ AS v", " /* "),
        ("SELECT $a$-- x$a$ AS v -- a comment", "-- x"),
        ("SELECT /* c */ $$*/ it's$$ AS v", "*/ it's"),
    ] {
        let rows = server.query_text(sql).await;
        assert_eq!(rows.expect(sql), [value], "{sql}");
    }
    server
        .exec("SET application_name = $$a /* b$$ /* c */")
        .await
        .expect("SET with a comment mark in a dollar-quoted string");
    let shown = server.query_text("SHOW application_name").await;
    assert_eq!(shown.expect("SHOW"), ["a /* b"]);
}
