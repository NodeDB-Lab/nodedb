// SPDX-License-Identifier: BUSL-1.1

//! A Lite session hears of a function, a procedure and a trigger when their
//! statement commits, and never of one that rolls back.

use nodedb::control::server::sync::definition_fanout::DefinitionFrame;
use nodedb_test_support::pgwire_harness::TestServer;
use nodedb_types::DatabaseId;
use nodedb_types::sync::wire::{DefinitionSyncMsg, SyncFrame};
use tokio::sync::mpsc::Receiver;

const DEFINITIONS: [&str; 3] = [
    "CREATE FUNCTION dst_f(x INT) RETURNS INT AS SELECT x + 1",
    "CREATE PROCEDURE dst_p(x INT) AS BEGIN INSERT INTO dst (id) VALUES ('p'); END",
    "CREATE TRIGGER dst_t AFTER INSERT ON dst FOR EACH ROW \
     BEGIN INSERT INTO dst_log (id) VALUES (NEW.id); END",
];

/// Lite sessions of the default database, one for each tenant the harness user
/// can belong to.
struct Lite(Vec<Receiver<DefinitionFrame>>);

impl Lite {
    fn connect(server: &TestServer) -> Self {
        Self(
            [0, 1]
                .into_iter()
                .map(|tenant| {
                    server.shared.definition_sync_fanout.register(
                        format!("lite-{tenant}"),
                        tenant,
                        DatabaseId::DEFAULT,
                    )
                })
                .collect(),
        )
    }

    /// The `action name` of each message that arrived since the last call.
    fn heard(&mut self) -> Vec<String> {
        let mut heard = Vec::new();
        for session in &mut self.0 {
            while let Ok(frame) = session.try_recv() {
                let frame = SyncFrame::from_bytes(&frame.bytes).expect("frame");
                let message: DefinitionSyncMsg = frame.decode_body().expect("message");
                heard.push(format!("{} {}", message.action, message.name));
            }
        }
        heard
    }
}

async fn run(server: &TestServer, sql: &str) {
    server
        .exec(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lite_hears_of_a_definition_at_commit_and_not_at_rollback() {
    let server = TestServer::start().await;
    run(&server, "CREATE COLLECTION dst (id STRING PRIMARY KEY)").await;
    run(&server, "CREATE COLLECTION dst_log (id STRING PRIMARY KEY)").await;
    let mut lite = Lite::connect(&server);

    run(&server, "BEGIN").await;
    for sql in DEFINITIONS {
        run(&server, sql).await;
    }
    run(&server, "ROLLBACK").await;
    assert_eq!(lite.heard(), Vec::<String>::new(), "nothing was committed");

    run(&server, "BEGIN").await;
    for sql in DEFINITIONS {
        run(&server, sql).await;
    }
    assert_eq!(
        lite.heard(),
        Vec::<String>::new(),
        "nothing is committed yet"
    );
    run(&server, "COMMIT").await;
    assert_eq!(lite.heard(), ["put dst_f", "put dst_p", "put dst_t"]);

    run(&server, "BEGIN").await;
    run(&server, "DROP FUNCTION dst_f").await;
    run(&server, "ROLLBACK").await;
    assert_eq!(lite.heard(), Vec::<String>::new(), "dst_f is still there");

    run(&server, "DROP TRIGGER dst_t").await;
    assert_eq!(lite.heard(), ["delete dst_t"]);
}
