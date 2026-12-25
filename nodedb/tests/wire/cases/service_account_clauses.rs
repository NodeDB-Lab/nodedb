// SPDX-License-Identifier: BUSL-1.1

//! `CREATE SERVICE ACCOUNT` refuses a word it does not read, so a misspelled
//! clause never yields an account with the default role.

use nodedb_test_support::pgwire_harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_misspelled_clause_creates_no_account() {
    let srv = TestServer::start().await;

    for sql in [
        "CREATE SERVICE ACCOUNT sa_typo ROL readonly",
        "CREATE SERVICE ACCOUNT sa_typo ROLE",
        "CREATE SERVICE ACCOUNT sa_typo ROLE readonly EXTRA",
        "CREATE SERVICE ACCOUNT sa_typo FOR DATABSE default",
    ] {
        let err = srv.exec(sql).await.expect_err(sql);
        assert!(err.contains("42601"), "{sql}: {err}");
    }

    // The name is still free: no refused statement created it.
    srv.exec("CREATE SERVICE ACCOUNT sa_typo ROLE readonly;")
        .await
        .expect("a well-formed statement creates the account");
}
