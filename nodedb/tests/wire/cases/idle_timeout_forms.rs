// SPDX-License-Identifier: BUSL-1.1

//! `ALTER DATABASE .. SET IDLE_TIMEOUT` accepts a value with and without `=`.
//!
//! Mutation: a parser that requires `=` answers `42601` for the bare form.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_timeout_takes_a_value_with_and_without_equals() {
    let server = TestServer::start().await;
    for value in ["1800", "= 1800", "0", "= 0"] {
        let sql = format!("ALTER DATABASE default SET IDLE_TIMEOUT {value}");
        server
            .exec(&sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
    for value in ["-1", "= -1", "1800 junk", "soon"] {
        server
            .expect_error(
                &format!("ALTER DATABASE default SET IDLE_TIMEOUT {value}"),
                "SQLSTATE 42601",
            )
            .await;
    }
}
