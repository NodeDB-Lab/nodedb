// SPDX-License-Identifier: BUSL-1.1

//! `CREATE API KEY ... WITH SCOPES` takes a comma-separated list of quoted
//! scope names, and each name resolves on its own.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_comma_separated_scope_list_resolves_every_name() {
    let server = TestServer::start().await;
    server.exec("CREATE COLLECTION sk_a").await.unwrap();
    server.exec("CREATE COLLECTION sk_b").await.unwrap();
    server
        .exec("DEFINE SCOPE 'sk_read_a' AS READ ON sk_a")
        .await
        .unwrap();
    server
        .exec("DEFINE SCOPE 'sk_read_b' AS READ ON sk_b")
        .await
        .unwrap();

    server
        .exec("CREATE API KEY FOR nodedb WITH SCOPES 'sk_read_a', 'sk_read_b'")
        .await
        .expect("two quoted scope names separated by a comma");
    server
        .exec("CREATE API KEY FOR nodedb WITH SCOPES 'sk_read_a'")
        .await
        .expect("one quoted scope name");
    server
        .expect_error(
            "CREATE API KEY FOR nodedb WITH SCOPES 'sk_read_a', 'sk_missing'",
            "sk_missing",
        )
        .await;
}
