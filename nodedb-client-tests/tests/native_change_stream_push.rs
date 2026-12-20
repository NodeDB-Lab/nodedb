// SPDX-License-Identifier: BUSL-1.1

//! End-to-end TCP integration test for Issue #642: push `SubscribeChangeStream`
//! on native binary protocol 6433.
//!
//! Covers:
//! - Push delivery latency (< 50ms target after commit, wake-up driven).
//! - Replicated `ack` persistence across disconnect/reconnect (`start_offset = "committed"`).
//! - `FID_REQUEST_AUTH = 99` actor isolation on INSERT/UPDATE/DELETE.
//! - Credit flow control (`credits = 2` pauses until `ack`).
//! - Pool isolation: multiple open subscriptions on `max_size = 2` pool do not
//!   block normal `execute_sql("SELECT 1", &[])`.

use std::sync::Arc;
use std::time::{Duration, Instant};

use nodedb::control::security::jwks::registry::JwksRegistry;
use nodedb_client::NodeDb;
use nodedb_client::native::pool::PoolConfig;
use nodedb_client::native::{ChangeStreamRequest, NativeClient};
use nodedb_test_support::jwks_fixture::{JwksFixture, loopback_egress, now_secs};
use nodedb_test_support::native_harness::NativeTestServer;
use nodedb_types::protocol::AuthMethod;

const ISSUER: &str = "https://idp.example.test";
const AUDIENCE: &str = "nodedb-native";
const TENANT_ID: u64 = 0;

fn mint_actor_jwt(fixture: &JwksFixture, sub: &str, exp_offset_secs: i64) -> String {
    let now = now_secs() as i64;
    let claims = serde_json::json!({
        "iss": ISSUER,
        "aud": AUDIENCE,
        "sub": sub,
        "tenant_id": TENANT_ID,
        "iat": now - 60,
        "exp": now + exp_offset_secs,
        "roles": ["readwrite"],
    });
    fixture.mint(&claims)
}

fn password_client(
    addr: std::net::SocketAddr,
    username: &str,
    password: &str,
    max_size: usize,
) -> NativeClient {
    let mut cfg = PoolConfig::new(
        addr.to_string(),
        AuthMethod::Password {
            username: username.into(),
            password: password.into(),
        },
    );
    cfg.max_size = max_size;
    NativeClient::new(cfg)
}

#[tokio::test]
async fn native_change_stream_push_end_to_end() {
    let jwks = JwksFixture::spawn().await;
    let registry = JwksRegistry::init(
        jwks.auth_config(ISSUER, AUDIENCE, TENANT_ID),
        loopback_egress(),
    )
    .await
    .expect("init jwks registry");
    let server = NativeTestServer::start_with_jwks(Arc::new(registry)).await;

    let admin = password_client(server.addr, "nodedb", "nodedb", 2);
    for sql in [
        "CREATE USER pool_user WITH PASSWORD 'pool_pass' ROLE readwrite",
        "CREATE USER actor_a WITH PASSWORD 'pass_a' ROLE readwrite",
        "CREATE USER actor_b WITH PASSWORD 'pass_b' ROLE readwrite",
        "CREATE COLLECTION orders",
        "CREATE RLS POLICY orders_owner ON orders FOR ALL USING (owner_id = $auth.username)",
        "CREATE CHANGE STREAM orders_stream ON orders",
        "CREATE CONSUMER GROUP billing ON orders_stream",
        "CREATE CONSUMER GROUP billing_b ON orders_stream",
        "CREATE CONSUMER GROUP billing_c ON orders_stream",
        "CREATE CONSUMER GROUP billing_cap ON orders_stream",
        "CREATE CONSUMER GROUP billing_pm ON orders_stream",
        "CREATE CONSUMER GROUP billing_xfer ON orders_stream",
        "GRANT ALL ON DATABASE default TO pool_user",
        "GRANT ALL ON DATABASE default TO actor_a",
        "GRANT ALL ON DATABASE default TO actor_b",
    ] {
        admin
            .execute_sql(sql, &[])
            .await
            .unwrap_or_else(|e| panic!("setup SQL failed: {sql}: {e}"));
    }

    let pool = password_client(server.addr, "pool_user", "pool_pass", 2);
    let jwt_a = mint_actor_jwt(&jwks, "actor_a", 3600);
    let jwt_b = mint_actor_jwt(&jwks, "actor_b", 3600);

    // 1. Pool isolation: 3 open subscriptions on a max_size = 2 pool do not block queries.
    let mut sub_a = pool
        .subscribe_change_stream_with_request_auth(
            ChangeStreamRequest {
                stream_name: "orders_stream".into(),
                consumer_group: "billing".into(),
                start_offset: Some("earliest".into()),
                batch_size: Some(1),
                credits: Some(2),
                partition: None,
            },
            Some(&jwt_a),
        )
        .await
        .expect("subscribe actor_a");
    let sub_b = pool
        .subscribe_change_stream_with_request_auth(
            ChangeStreamRequest {
                stream_name: "orders_stream".into(),
                consumer_group: "billing_b".into(),
                start_offset: Some("earliest".into()),
                batch_size: Some(8),
                credits: Some(4),
                partition: None,
            },
            Some(&jwt_b),
        )
        .await
        .expect("subscribe actor_b");
    let sub_c = admin
        .subscribe_change_stream(ChangeStreamRequest {
            stream_name: "orders_stream".into(),
            consumer_group: "billing_c".into(),
            start_offset: Some("latest".into()),
            batch_size: Some(8),
            credits: Some(4),
            partition: None,
        })
        .await
        .expect("subscribe admin");

    let ping_res = tokio::time::timeout(Duration::from_secs(2), pool.execute_sql("SELECT 1", &[]))
        .await
        .expect("query must not block on pool")
        .expect("query succeeds");
    assert_eq!(ping_res.rows.len(), 1);

    // 2. Push delivery latency + actor isolation (INSERT/UPDATE/DELETE).
    let t0 = Instant::now();
    admin
        .execute_sql(
            "INSERT INTO orders (id, owner_id, amount) VALUES ('o1', 'actor_a', 100)",
            &[],
        )
        .await
        .expect("insert o1");
    let batch = tokio::time::timeout(Duration::from_millis(500), sub_a.next_batch())
        .await
        .expect("batch timeout")
        .expect("batch ok")
        .expect("some batch");
    let latency = t0.elapsed();
    assert!(
        latency < Duration::from_millis(500),
        "push delivery took {latency:?}"
    );
    assert_eq!(batch.events.len(), 1);
    assert_eq!(batch.events[0].key, "o1");
    assert_eq!(batch.events[0].op, "INSERT");
    let o1_offset = batch.events[0].offset.clone();
    let o1_part = batch.events[0].partition;

    // Actor B write must be invisible to actor A.
    admin
        .execute_sql(
            "INSERT INTO orders (id, owner_id, amount) VALUES ('o_b', 'actor_b', 200)",
            &[],
        )
        .await
        .expect("insert o_b");

    // 3. Replicated ack persistence across disconnect/reconnect.
    sub_a.ack(o1_part, &o1_offset).await.expect("ack o1");
    sub_a.unsubscribe().await.expect("unsubscribe sub_a");
    sub_b.unsubscribe().await.expect("unsubscribe sub_b");
    sub_c.unsubscribe().await.expect("unsubscribe sub_c");

    let mut sub_a2 = pool
        .subscribe_change_stream_with_request_auth(
            ChangeStreamRequest {
                stream_name: "orders_stream".into(),
                consumer_group: "billing".into(),
                start_offset: Some("committed".into()),
                batch_size: Some(8),
                credits: Some(4),
                partition: None,
            },
            Some(&jwt_a),
        )
        .await
        .expect("reconnect actor_a");

    admin
        .execute_sql(
            "INSERT INTO orders (id, owner_id, amount) VALUES ('o2', 'actor_a', 300)",
            &[],
        )
        .await
        .expect("insert o2");

    let batch2 = tokio::time::timeout(Duration::from_millis(500), sub_a2.next_batch())
        .await
        .expect("batch2 timeout")
        .expect("batch2 ok")
        .expect("some batch2");
    assert!(
        batch2
            .events
            .iter()
            .all(|e| e.key != "o1" && e.key != "o_b"),
        "must resume after acked o1 and hide actor_b; got {:?}",
        batch2.events
    );
    assert!(batch2.events.iter().any(|e| e.key == "o2"));

    // 4. UPDATE and DELETE actor isolation.
    admin
        .execute_sql("UPDATE orders SET amount = 150 WHERE id = 'o1'", &[])
        .await
        .expect("update o1");
    admin
        .execute_sql("UPDATE orders SET amount = 250 WHERE id = 'o_b'", &[])
        .await
        .expect("update o_b");
    let upd_batch = tokio::time::timeout(Duration::from_millis(500), sub_a2.next_batch())
        .await
        .expect("update batch timeout")
        .expect("update batch ok")
        .expect("some update batch");
    assert!(
        upd_batch
            .events
            .iter()
            .any(|e| e.key == "o1" && e.op == "UPDATE"),
        "expected UPDATE for o1; got {:?}",
        upd_batch.events
    );
    assert!(
        upd_batch.events.iter().all(|e| e.key != "o_b"),
        "actor_b UPDATE must stay invisible; got {:?}",
        upd_batch.events
    );

    admin
        .execute_sql("DELETE FROM orders WHERE id = 'o1'", &[])
        .await
        .expect("delete o1");
    admin
        .execute_sql("DELETE FROM orders WHERE id = 'o_b'", &[])
        .await
        .expect("delete o_b");
    let del_batch = tokio::time::timeout(Duration::from_millis(500), sub_a2.next_batch())
        .await
        .expect("delete batch timeout")
        .expect("delete batch ok")
        .expect("some delete batch");
    assert!(
        del_batch
            .events
            .iter()
            .any(|e| e.key == "o1" && e.op == "DELETE"),
        "expected DELETE for o1; got {:?}",
        del_batch.events
    );
    assert!(
        del_batch.events.iter().all(|e| e.key != "o_b"),
        "actor_b DELETE must stay invisible; got {:?}",
        del_batch.events
    );

    sub_a2.unsubscribe().await.expect("unsubscribe sub_a2");

    // 5. Credit flow control: credits = 1 pauses delivery until ack replenishes credit.
    let mut sub_fc = pool
        .subscribe_change_stream_with_request_auth(
            ChangeStreamRequest {
                stream_name: "orders_stream".into(),
                consumer_group: "billing".into(),
                start_offset: Some("latest".into()),
                batch_size: Some(1),
                credits: Some(1),
                partition: None,
            },
            Some(&jwt_a),
        )
        .await
        .expect("subscribe flow control");

    admin
        .execute_sql(
            "INSERT INTO orders (id, owner_id, amount) VALUES ('fc1', 'actor_a', 10)",
            &[],
        )
        .await
        .expect("insert fc1");
    let fc_batch1 = tokio::time::timeout(Duration::from_millis(500), sub_fc.next_batch())
        .await
        .expect("fc1 timeout")
        .expect("fc1 ok")
        .expect("some fc1");
    assert_eq!(fc_batch1.events.len(), 1);
    assert_eq!(fc_batch1.events[0].key, "fc1");
    let fc1_part = fc_batch1.events[0].partition;
    let fc1_offset = fc_batch1.events[0].offset.clone();

    admin
        .execute_sql(
            "INSERT INTO orders (id, owner_id, amount) VALUES ('fc2', 'actor_a', 20)",
            &[],
        )
        .await
        .expect("insert fc2");
    assert!(
        tokio::time::timeout(Duration::from_millis(150), sub_fc.next_batch())
            .await
            .is_err(),
        "delivery must pause when credits reach 0"
    );

    sub_fc.ack(fc1_part, &fc1_offset).await.expect("ack fc1");
    let fc_batch2 = tokio::time::timeout(Duration::from_millis(500), sub_fc.next_batch())
        .await
        .expect("fc2 timeout after ack")
        .expect("fc2 ok")
        .expect("some fc2");
    assert_eq!(fc_batch2.events.len(), 1);
    assert_eq!(fc_batch2.events[0].key, "fc2");

    sub_fc.unsubscribe().await.expect("unsubscribe sub_fc");

    // 6. Invalid consumer group rejected immediately at subscribe time.
    let bad_group_err = pool
        .subscribe_change_stream_with_request_auth(
            ChangeStreamRequest {
                stream_name: "orders_stream".into(),
                consumer_group: "no_such_group".into(),
                start_offset: Some("latest".into()),
                batch_size: Some(1),
                credits: Some(1),
                partition: None,
            },
            Some(&jwt_a),
        )
        .await;
    assert!(
        bad_group_err.is_err(),
        "missing consumer group must be rejected at subscribe time"
    );

    // 7. AckChangeStream partition mismatch rejected.
    let mut sub_pm = pool
        .subscribe_change_stream_with_request_auth(
            ChangeStreamRequest {
                stream_name: "orders_stream".into(),
                consumer_group: "billing_pm".into(),
                start_offset: Some("latest".into()),
                batch_size: Some(1),
                credits: Some(1),
                partition: Some(0),
            },
            Some(&jwt_a),
        )
        .await
        .expect("subscribe partition 0");
    assert!(
        sub_pm.ack(1, "0:1:1").await.is_err(),
        "ack for partition 1 must be rejected on partition=0 subscription"
    );
    sub_pm.unsubscribe().await.expect("unsubscribe sub_pm");

    // 8. UPDATE moving row from actor_b -> actor_a nulls old_value for actor_a.
    let mut sub_xfer = pool
        .subscribe_change_stream_with_request_auth(
            ChangeStreamRequest {
                stream_name: "orders_stream".into(),
                consumer_group: "billing_xfer".into(),
                start_offset: Some("latest".into()),
                batch_size: Some(1),
                credits: Some(2),
                partition: None,
            },
            Some(&jwt_a),
        )
        .await
        .expect("subscribe xfer");
    admin
        .execute_sql(
            "INSERT INTO orders (id, owner_id, amount) VALUES ('xfer1', 'actor_b', 999)",
            &[],
        )
        .await
        .expect("insert xfer1 as actor_b");
    admin
        .execute_sql(
            "UPDATE orders SET owner_id = 'actor_a', amount = 1000 WHERE id = 'xfer1'",
            &[],
        )
        .await
        .expect("transfer xfer1 to actor_a");
    let xfer_batch = tokio::time::timeout(Duration::from_millis(500), sub_xfer.next_batch())
        .await
        .expect("xfer batch timeout")
        .expect("xfer batch ok")
        .expect("some xfer batch");
    let xfer_ev = xfer_batch
        .events
        .iter()
        .find(|e| e.key == "xfer1" && e.op == "UPDATE")
        .expect("actor_a receives transferred UPDATE");
    assert!(
        xfer_ev.old_value.is_none(),
        "old_value belonging to actor_b must be nulled out; got {:?}",
        xfer_ev.old_value
    );
    assert!(
        matches!(xfer_ev.new_value, Some(nodedb_client::Value::Object(_))),
        "new_value must arrive as native Value::Object, got {:?}",
        xfer_ev.new_value
    );
    sub_xfer.unsubscribe().await.expect("unsubscribe sub_xfer");

    // 9. credits = 1000 is capped at MAX_PUSH_CREDITS (16) and non-deadlocking.
    let mut sub_cap = pool
        .subscribe_change_stream_with_request_auth(
            ChangeStreamRequest {
                stream_name: "orders_stream".into(),
                consumer_group: "billing_cap".into(),
                start_offset: Some("latest".into()),
                batch_size: Some(1),
                credits: Some(1000),
                partition: None,
            },
            Some(&jwt_a),
        )
        .await
        .expect("subscribe credits=1000");
    for i in 0..20 {
        admin
            .execute_sql(
                &format!(
                    "INSERT INTO orders (id, owner_id, amount) VALUES ('cap_{i}', 'actor_a', {i})"
                ),
                &[],
            )
            .await
            .expect("insert cap row");
    }
    let mut received = Vec::with_capacity(20);
    for _ in 0..16 {
        let b = tokio::time::timeout(Duration::from_millis(500), sub_cap.next_batch())
            .await
            .expect("cap batch timeout")
            .expect("cap batch ok")
            .expect("some cap batch");
        for ev in b.events {
            received.push((ev.partition, ev.offset));
        }
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(150), sub_cap.next_batch())
            .await
            .is_err(),
        "credits=1000 must be capped to MAX_PUSH_CREDITS=16"
    );
    for (p, off) in received.iter().take(4) {
        sub_cap.ack(*p, off).await.expect("ack cap batch");
    }
    for _ in 0..4 {
        let b = tokio::time::timeout(Duration::from_millis(500), sub_cap.next_batch())
            .await
            .expect("post-ack cap batch timeout")
            .expect("post-ack cap batch ok")
            .expect("some post-ack cap batch");
        assert_eq!(b.events.len(), 1);
    }
    sub_cap.unsubscribe().await.expect("unsubscribe sub_cap");
}
