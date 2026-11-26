// SPDX-License-Identifier: BUSL-1.1

//! A LATERAL reference under RIGHT or FULL, over the native protocol.
//!
//! PostgreSQL refuses it with SQLSTATE `42P10`, a message naming the
//! relation, and a DETAIL line. The native frame carries all three, as the
//! pgwire frame does.

use nodedb_test_support::native_harness::{do_handshake, send_sql};
use nodedb_test_support::pgwire_harness::TestServer;

use nodedb_types::error::sqlstate;
use nodedb_types::protocol::HelloFrame;
use nodedb_types::protocol::opcodes::ResponseStatus;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_right_lateral_reference_is_42p10_with_its_detail() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION nlr_users (id TEXT PRIMARY KEY, name TEXT) \
         WITH (engine='document_strict')",
        "CREATE COLLECTION nlr_orders (k TEXT PRIMARY KEY, cust_id TEXT, amount INT) \
         WITH (engine='document_strict')",
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let addr = format!("127.0.0.1:{}", server.native_port)
        .parse()
        .expect("native addr");
    let (mut stream, _ack) = do_handshake(addr, &HelloFrame::current())
        .await
        .expect("native handshake");

    for (seq, kind) in [(1, "RIGHT"), (2, "FULL")] {
        let sql = format!(
            "SELECT u.id FROM nlr_users u {kind} JOIN LATERAL (SELECT o.amount \
             FROM nlr_orders o WHERE o.cust_id = u.id) x ON true"
        );
        let resp = send_sql(&mut stream, seq, &sql).await;
        assert_eq!(resp.status, ResponseStatus::Error, "{sql}");
        let error = resp.error.expect("error payload expected");
        assert_eq!(error.code, sqlstate::INVALID_COLUMN_REFERENCE, "{sql}");
        assert_eq!(
            error.message, "invalid reference to FROM-clause entry for table \"u\"",
            "{sql}"
        );
        assert_eq!(
            error.detail.as_deref(),
            Some("The combined JOIN type must be INNER or LEFT for a LATERAL reference."),
            "{sql}"
        );
    }
}
