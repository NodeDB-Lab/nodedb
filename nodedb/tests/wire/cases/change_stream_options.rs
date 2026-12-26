// SPDX-License-Identifier: BUSL-1.1

//! `CREATE CHANGE STREAM ... WITH (...)` refuses an option value it cannot use.

use crate::harness::TestServer;

const KAFKA: &str = "BROKERS = 'kafka.example.com:9092', TOPIC = 't'";

#[tokio::test]
async fn an_option_value_with_no_meaning_is_refused() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION option_docs (id TEXT PRIMARY KEY) WITH (engine='document_strict')")
        .await
        .expect("create collection");

    for (options, named) in [
        ("FORMAT = 'xml'".to_owned(), "FORMAT"),
        ("RETRY = 'abc'".to_owned(), "RETRY"),
        ("DELIVERY = 'mail'".to_owned(), "DELIVERY"),
        (
            format!("DELIVERY = 'kafka', DELIVERY = 'mail', {KAFKA}"),
            "DELIVERY",
        ),
        (
            format!("DELIVERY = 'webhook', DELIVERY = 'kafka', {KAFKA}"),
            "DELIVERY",
        ),
        (
            format!("DELIVERY = 'kafka', FORMAT = 'msgpack', {KAFKA}"),
            "FORMAT",
        ),
        (
            format!("DELIVERY = 'kafka', TRANSACTIONAL = 'yes', {KAFKA}"),
            "TRANSACTIONAL",
        ),
        ("DELIVERY = 'kafka', TOPIC = 't'".to_owned(), "BROKERS"),
    ] {
        let error = server
            .exec(&format!(
                "CREATE CHANGE STREAM refused ON option_docs WITH ({options})"
            ))
            .await
            .expect_err(&options);
        assert!(error.contains("42601"), "{options}: {error}");
        assert!(error.contains(named), "{options}: {error}");
    }

    server
        .exec("CREATE CHANGE STREAM accepted ON option_docs WITH (FORMAT = 'msgpack')")
        .await
        .expect("a known format");
}
