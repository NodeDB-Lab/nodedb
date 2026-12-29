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
