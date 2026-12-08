// SPDX-License-Identifier: BUSL-1.1

//! A RESP write on a KV collection with a write policy resolves its rows
//! before it is proposed. An admitted write applies and answers the command's
//! own reply. A refused write answers `NOPERM` and changes nothing.

use crate::harness::TestServer;
use crate::harness::resp_client::Reply;

const COLLECTION: &str = "resp_governed";
const USER: &str = "resp_governed_writer";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_governed_resp_write_applies_or_refuses() {
    let server = TestServer::start().await;
    server
        .exec(&format!(
            "CREATE COLLECTION {COLLECTION} (id TEXT PRIMARY KEY, owner TEXT, note TEXT) \
             WITH (engine='kv')"
        ))
        .await
        .unwrap();
    for (id, owner) in [("r_drop", USER), ("r_mine", USER), ("r_theirs", "alice")] {
        server
            .exec(&format!(
                "INSERT INTO {COLLECTION} (id, owner, note) VALUES ('{id}', '{owner}', 'before')"
            ))
            .await
            .unwrap();
    }
    let mut client = server.resp_session(USER, COLLECTION).await;
    server
        .exec(&format!(
            "CREATE RLS POLICY resp_governed_w ON {COLLECTION} FOR WRITE \
             USING (owner = $auth.username)"
        ))
        .await
        .unwrap();

    let reply = client.cmd(&["HSET", "r_mine", "note", "after"]).await;
    assert!(matches!(reply, Reply::Integer(_)), "HSET r_mine: {reply:?}");
    let reply = client.cmd(&["DEL", "r_drop"]).await;
    assert_eq!(reply, Reply::Integer(1), "DEL r_drop");

    for command in [
        &["HSET", "r_theirs", "note", "after"][..],
        &["DEL", "r_theirs"][..],
    ] {
        let reply = client.cmd(command).await;
        assert!(
            matches!(&reply, Reply::Error(message) if message.starts_with("NOPERM")),
            "{command:?}: {reply:?}"
        );
    }

    let stored = server
        .query_rows(&format!(
            "SELECT id, owner, note FROM {COLLECTION} ORDER BY id"
        ))
        .await
        .unwrap();
    assert_eq!(
        stored,
        [["r_mine", USER, "after"], ["r_theirs", "alice", "before"]]
    );
}
