// SPDX-License-Identifier: BUSL-1.1

//! A cross-shard `TRANSFER_ITEM` gives the destination row the item's expiry.

use nodedb_types::id::DatabaseId;

use crate::harness::TestServer;
use crate::harness::resp_client::Reply;

const SOURCE: &str = "ttl_move_src";

fn vshard_of(name: &str) -> u32 {
    nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, name)
        .vshard()
        .as_u32()
}

/// A destination name on another vShard than `SOURCE`.
fn dest() -> String {
    (0..)
        .map(|n| format!("ttl_move_dst_{n}"))
        .find(|name| vshard_of(name) != vshard_of(SOURCE))
        .expect("a name on another vShard")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_shard_move_gives_the_destination_the_item_expiry() {
    let server = TestServer::start_multicores(2).await;
    let dest = dest();
    for collection in [SOURCE, dest.as_str()] {
        server
            .exec(&format!(
                "CREATE COLLECTION {collection} (key TEXT PRIMARY KEY, owner TEXT) \
                 WITH (engine='kv')"
            ))
            .await
            .expect("create the collection");
    }
    // A timed item, and a permanent item whose destination key is timed.
    for insert in [
        format!("INSERT INTO {SOURCE} (key, owner, ttl) VALUES ('alice:sword', 'alice', 600)"),
        format!("INSERT INTO {SOURCE} (key, owner) VALUES ('alice:shield', 'alice')"),
        format!("INSERT INTO {dest} (key, owner, ttl) VALUES ('bob:shield', 'bob', 600)"),
    ] {
        server.exec(&insert).await.expect("store the row");
    }

    for item in ["sword", "shield"] {
        server
            .exec(&format!(
                "SELECT TRANSFER_ITEM('{SOURCE}', '{dest}', '{item}', 'alice', 'bob')"
            ))
            .await
            .expect("move the item");
    }

    // `sword` is timed and stays so. `shield` is permanent, over a timed key.
    let mut resp = server.resp_session("ttl_move_user", &dest).await;
    let mut ttl = async |key: &str| match resp.cmd(&["TTL", key]).await {
        Reply::Integer(seconds) => seconds,
        other => panic!("expected an Integer TTL reply, got {other:?}"),
    };
    let sword = ttl("bob:sword").await;
    assert!((1..=600).contains(&sword), "bob:sword got {sword}");
    assert_eq!(ttl("bob:shield").await, -1);
}
