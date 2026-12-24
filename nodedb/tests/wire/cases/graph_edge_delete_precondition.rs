// SPDX-License-Identifier: BUSL-1.1

//! A governed `GRAPH DELETE EDGE` whose edge changes between the policy
//! decision and the write.
//!
//! The `write_resolve::before_propose::<collection>` gate parks the delete
//! after the policy decided the stored edge. The test commits a new version
//! of the edge while the delete is parked, then releases it. The delete must
//! decide the policy again on the edge that exists now. An edge the policy
//! excludes stays, and an edge it still admits is deleted.
//!
//! Every edge here lives on two vShards, so the delete is one transaction
//! with two participants.

#![cfg(feature = "failpoints")]

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::Duration;

use nodedb_test_support::native_harness::{open_trust_session, send_request_within};
use nodedb_types::id::VShardId;
use nodedb_types::protocol::opcodes::ResponseStatus;
use nodedb_types::protocol::{OpCode, TextFields};

use crate::harness::TestServer;

const PASSWORD: &str = "graph-edge-precondition-secret-7";
const USER: &str = "gep_user";
const COLLECTION: &str = "gep";
/// How long a native request waits for its parked answer.
const PARKED_BOUND: Duration = Duration::from_secs(60);

/// The premise of this file: each edge has two homes.
#[test]
fn every_edge_has_two_homes() {
    for (src, dst) in [("a", "b"), ("c", "d")] {
        assert_ne!(
            VShardId::from_key(src.as_bytes()),
            VShardId::from_key(dst.as_bytes()),
            "rename the endpoints until the two hashes differ"
        );
    }
}

fn insert(src: &str, dst: &str, owner: &str, weight: u32) -> String {
    format!(
        "GRAPH INSERT EDGE IN '{COLLECTION}' FROM '{src}' TO '{dst}' TYPE 'knows' \
         PROPERTIES '{{\"owner\":\"{owner}\",\"w\":{weight}}}'"
    )
}

/// A server with a write policy on `COLLECTION` and two edges `USER` owns.
/// A decided delete parks until `release` exists.
async fn parked_fixture(release: &Path) -> TestServer {
    let server = TestServer::start_with_failpoints(&format!(
        "write_resolve::before_propose::{COLLECTION}=wait_file({})",
        release.display()
    ))
    .await;
    for sql in [
        format!("CREATE COLLECTION {COLLECTION}"),
        insert("a", "b", USER, 1),
        insert("c", "d", USER, 1),
        format!("CREATE USER {USER} PASSWORD '{PASSWORD}'"),
        format!("GRANT ROLE readwrite TO {USER}"),
        format!(
            "CREATE RLS POLICY gep_owner ON {COLLECTION} FOR WRITE \
             USING (owner = $auth.username)"
        ),
    ] {
        server
            .exec(&sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    server
}

/// Wait until the gate reports the delete parked, commit `change`, then
/// release the delete.
async fn change_then_release(server: &TestServer, release: &Path, change: &str) {
    let mut marker = release.as_os_str().to_owned();
    marker.push(".parked");
    let marker = PathBuf::from(marker);
    let mut parked = false;
    for _ in 0..600 {
        if marker.exists() {
            parked = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(parked, "the delete never reached the gate");
    tokio::time::timeout(Duration::from_secs(30), server.exec(change))
        .await
        .expect("the concurrent edge write did not return while the delete was parked")
        .expect("the concurrent edge write");
    std::fs::write(release, b"release").expect("release the parked delete");
}

/// Run `sql` as `USER` while `change` lands between its decision and its
/// write. `Err` carries the server's message.
async fn delete_racing(sql: &str, change: &str) -> (TestServer, Result<(), String>) {
    let gate_dir = tempfile::tempdir().expect("gate tempdir");
    let release = gate_dir.path().join("release-delete");
    let server = parked_fixture(&release).await;
    let (client, handle) = server
        .connect_as(USER, PASSWORD)
        .await
        .expect("connect as the governed user");
    let sql = sql.to_owned();
    let parked = tokio::spawn(async move {
        client.simple_query(&sql).await.map(|_| ()).map_err(|e| {
            e.as_db_error()
                .map(|db| db.message().to_string())
                .unwrap_or_else(|| e.to_string())
        })
    });
    change_then_release(&server, &release, change).await;
    let result = parked.await.expect("the parked delete task");
    handle.abort();
    (server, result)
}

/// The neighbors of `node` in `direction`, read as the superuser. The two
/// directions read the edge's two homes.
async fn neighbors(server: &TestServer, node: &str, direction: &str) -> BTreeSet<String> {
    let rows = server
        .query_text(&format!(
            "GRAPH NEIGHBORS IN '{COLLECTION}' OF '{node}' DIRECTION {direction}"
        ))
        .await
        .unwrap_or_else(|e| panic!("read neighbors of {node}: {e}"));
    rows.iter()
        .flat_map(|row| serde_json::from_str::<Vec<serde_json::Value>>(row).unwrap_or_default())
        .filter_map(|entry| entry.get("node")?.as_str().map(str::to_owned))
        .collect()
}

/// Whether the edge is live on its source home and on its target home.
async fn homes_hold(server: &TestServer, src: &str, dst: &str) -> (bool, bool) {
    (
        neighbors(server, src, "out").await.contains(dst),
        neighbors(server, dst, "in").await.contains(src),
    )
}

fn assert_rls_denied(result: Result<(), String>) {
    let message = result.expect_err("the edge belongs to another owner when the delete writes");
    assert!(message.contains("RLS"), "got: {message}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_keeps_an_edge_that_changed_owner_after_the_decision() {
    let (server, result) = delete_racing(
        &format!("GRAPH DELETE EDGE IN '{COLLECTION}' FROM 'a' TO 'b' TYPE 'knows'"),
        &insert("a", "b", "alice", 2),
    )
    .await;
    assert_rls_denied(result);
    assert_eq!(homes_hold(&server, "a", "b").await, (true, true));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_delete_with_one_changed_edge_deletes_none() {
    let (server, result) = delete_racing(
        &format!(
            "GRAPH DELETE EDGE IN '{COLLECTION}' FROM 'a' TO 'b' TYPE 'knows' \
             FROM 'c' TO 'd' TYPE 'knows'"
        ),
        &insert("c", "d", "alice", 2),
    )
    .await;
    assert_rls_denied(result);
    assert_eq!(homes_hold(&server, "a", "b").await, (true, true));
    assert_eq!(homes_hold(&server, "c", "d").await, (true, true));
}

/// The edge changed, and the policy still admits it: the second decision
/// lets the same statement delete it on both homes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_decides_again_when_the_changed_edge_is_still_owned() {
    let (server, result) = delete_racing(
        &format!("GRAPH DELETE EDGE IN '{COLLECTION}' FROM 'a' TO 'b' TYPE 'knows'"),
        &insert("a", "b", USER, 2),
    )
    .await;
    result.expect("the policy admits the changed edge");
    assert_eq!(homes_hold(&server, "a", "b").await, (false, false));
}

/// The native single-edge opcode, with `owner` as the edge's new owner.
async fn native_delete_racing(owner: &str) -> (TestServer, ResponseStatus) {
    let gate_dir = tempfile::tempdir().expect("gate tempdir");
    let release = gate_dir.path().join("release-delete");
    let server = parked_fixture(&release).await;
    let mut stream = open_trust_session(server.native_port, USER).await;
    let parked = tokio::spawn(async move {
        send_request_within(
            &mut stream,
            2,
            OpCode::EdgeDelete,
            TextFields {
                collection: Some(COLLECTION.into()),
                from_node: Some("a".into()),
                to_node: Some("b".into()),
                edge_type: Some("knows".into()),
                ..Default::default()
            },
            Some(PARKED_BOUND),
        )
        .await
    });
    change_then_release(&server, &release, &insert("a", "b", owner, 2)).await;
    let response = parked.await.expect("the parked delete task");
    (server, response.status)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_native_delete_keeps_an_edge_that_changed_owner_after_the_decision() {
    let (server, status) = native_delete_racing("alice").await;
    assert_eq!(status, ResponseStatus::Error);
    assert_eq!(homes_hold(&server, "a", "b").await, (true, true));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_native_delete_decides_again_when_the_changed_edge_is_still_owned() {
    let (server, status) = native_delete_racing(USER).await;
    assert_eq!(status, ResponseStatus::Ok);
    assert_eq!(homes_hold(&server, "a", "b").await, (false, false));
}
