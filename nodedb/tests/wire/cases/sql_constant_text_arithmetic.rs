// SPDX-License-Identifier: BUSL-1.1

//! Constant arithmetic over text that spells no number is refused.

use crate::harness::TestServer;

#[tokio::test]
async fn constant_arithmetic_over_non_numeric_text_is_refused() {
    let server = TestServer::start().await;
    for sql in ["SELECT 'abc' + 1", "SELECT 5 - 'x'"] {
        let err = server.query_text(sql).await.expect_err(sql);
        assert!(err.contains("SQLSTATE 22P02"), "{sql}: {err}");
    }
}
