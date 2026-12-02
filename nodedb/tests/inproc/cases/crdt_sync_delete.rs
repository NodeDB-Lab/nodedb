// SPDX-License-Identifier: BUSL-1.1

//! A sync delta that deletes a row closes the row's SQL projection.
//!
//! The sparse versioned store is the SQL view of a CRDT collection. A Loro
//! delete lands there as a tombstone version, as a SQL DELETE does. A read
//! of the current state no longer returns the row. A read `AS OF` a time
//! before the delete still returns it.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use nodedb_test_support::sync_client::DeltaOutcome;

use super::bitemporal_crdt_sync::{BITEMPORAL, PLAIN, PeerDoc, email, row_ids, sync_fixture};

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_millis() as i64
}

/// A sync upsert of `r1`, then a sync delete of `r1`, on a bitemporal and
/// on a plain CRDT collection. The current read omits `r1`. A read before
/// the delete returns it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sync_delete_delta_closes_the_row_on_every_crdt_collection() {
    let (server, mut client) = sync_fixture().await;
    for (peer, collection) in (61..).zip([BITEMPORAL, PLAIN]) {
        let mut doc = PeerDoc::new(peer);
        let upsert = doc.write(collection, "r1", &[email("r1@example.com")]);
        let outcome = client
            .push_delta(collection, "r1", peer, 1, upsert)
            .await
            .expect("push upsert");
        assert!(
            matches!(outcome, DeltaOutcome::Ack(_)),
            "{collection}: upsert: {outcome:?}"
        );
        assert_eq!(row_ids(&server, collection).await, ["r1"], "{collection}");

        // The cut sits in its own millisecond between the two versions.
        tokio::time::sleep(Duration::from_millis(20)).await;
        let before = now_ms();
        tokio::time::sleep(Duration::from_millis(20)).await;

        let delete = doc.delete(collection, "r1");
        let outcome = client
            .push_delta(collection, "r1", peer, 2, delete)
            .await
            .expect("push delete");
        assert!(
            matches!(outcome, DeltaOutcome::Ack(_)),
            "{collection}: delete: {outcome:?}"
        );

        assert!(
            row_ids(&server, collection).await.is_empty(),
            "{collection}: the current read still returns the deleted row"
        );
        let at_before = server
            .query_text(&format!(
                "SELECT id FROM {collection} AS OF SYSTEM TIME {before}"
            ))
            .await
            .unwrap_or_else(|e| panic!("{collection}: as-of read: {e}"));
        assert_eq!(
            at_before,
            ["r1"],
            "{collection}: a read before the delete returns the row"
        );
    }
}

/// A delta that deletes a row the server never held is acknowledged and
/// projects nothing. The stream keeps applying afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sync_delete_of_an_unknown_row_projects_nothing() {
    let (server, mut client) = sync_fixture().await;
    for (peer, collection) in (71..).zip([BITEMPORAL, PLAIN]) {
        // The row is created and deleted in one client document, and only
        // the merged result travels: the server never held `ghost`.
        let ghost = loro::LoroDoc::new();
        ghost.set_peer_id(peer).expect("peer id");
        ghost
            .get_map(collection)
            .insert_container("ghost", loro::LoroMap::new())
            .expect("row container")
            .insert("id", "ghost")
            .expect("id field");
        ghost.commit();
        ghost
            .get_map(collection)
            .delete("ghost")
            .expect("row delete");
        ghost.commit();
        let delta = ghost
            .export(loro::ExportMode::Snapshot)
            .expect("export snapshot");

        let outcome = client
            .push_delta(collection, "ghost", peer, 1, delta)
            .await
            .expect("push delete");
        assert!(
            matches!(outcome, DeltaOutcome::Ack(_)),
            "{collection}: {outcome:?}"
        );
        assert!(
            row_ids(&server, collection).await.is_empty(),
            "{collection}"
        );
        let history = server
            .query_text(&format!(
                "SELECT id FROM {collection} AS OF SYSTEM TIME NULL WHERE id = 'ghost'"
            ))
            .await
            .unwrap_or_else(|e| panic!("{collection}: audit read: {e}"));
        assert!(
            history.is_empty(),
            "{collection}: an unknown row gains no version: {history:?}"
        );

        let clean_peer = peer + 100;
        let clean = PeerDoc::new(clean_peer).write(collection, "ok", &[email("ok@example.com")]);
        let outcome = client
            .push_delta(collection, "ok", clean_peer, 2, clean)
            .await
            .expect("push clean delta");
        assert!(
            matches!(outcome, DeltaOutcome::Ack(_)),
            "{collection}: {outcome:?}"
        );
        assert_eq!(row_ids(&server, collection).await, ["ok"], "{collection}");
    }
}
