// SPDX-License-Identifier: BUSL-1.1

//! A lost definition notice reaches a tenant admin again, from the catalog.
//!
//! Origin keeps no notice after it is queued. A lost notice marks its
//! family, and the session sends a `CollectionResync` of the family's
//! pseudo-collection with its full current set:
//!
//! 1. A schedule created while no admin session is open reaches the next
//!    admin session: every new admin registration resyncs every family.
//! 2. A notice the client refuses with a `RowPushReject` is resynced in the
//!    same session.
//! 3. A principal that is not a tenant admin gets no notice and no resync,
//!    even when it sends a `RowPushReject` naming the family.

use nodedb_types::sync::wire::{
    CollectionResyncMsg, RowPushMsg, RowPushRefusal, RowPushRejectMsg, SyncMessageType,
};

use super::sync_push_support::{Harness, Ws, collect_quiet, next_of, send};

/// The pseudo-collection schedule notices sync under.
const SCHEDULES: &str = "_schedules";

fn create_schedule(name: &str) -> String {
    format!("CREATE SCHEDULE {name} CRON '0 3 * * *' AS BEGIN RETURN 1; END")
}

fn holds(data: &[u8], name: &str) -> bool {
    data.windows(name.len()).any(|w| w == name.as_bytes())
}

/// The next schedule-family resync whose rows hold `name`. `None` when no
/// such resync arrives.
async fn schedule_resync_holding(ws: &mut Ws, name: &str) -> Option<CollectionResyncMsg> {
    loop {
        let frame = next_of(ws, SyncMessageType::CollectionResync).await?;
        let resync: CollectionResyncMsg = frame.decode_body().expect("collection resync decodes");
        if resync.collection == SCHEDULES && holds(&resync.data, name) {
            return Some(resync);
        }
    }
}

/// The next schedule-family resync, whatever it holds.
async fn schedule_resync(ws: &mut Ws) -> CollectionResyncMsg {
    loop {
        let frame = next_of(ws, SyncMessageType::CollectionResync)
            .await
            .expect("an admin session gets a schedule resync");
        let resync: CollectionResyncMsg = frame.decode_body().expect("collection resync decodes");
        if resync.collection == SCHEDULES {
            return resync;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_notice_produced_while_offline_reaches_the_next_admin_session() {
    let h = Harness::start().await;
    h.exec(&create_schedule("notice_offline")).await;

    let mut admin = h.session("notice_offline_admin", &["tenant_admin"]).await;

    let resync = schedule_resync_holding(&mut admin, "notice_offline").await;
    assert!(
        resync.is_some(),
        "the admin session got no schedule resync holding the schedule created while it was offline"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_notice_is_resynced_in_the_same_session() {
    let h = Harness::start().await;
    let mut admin = h.session("notice_refused_admin", &["tenant_admin"]).await;
    // The connect-time resync goes out first, so the notice below is not
    // folded into it.
    schedule_resync(&mut admin).await;

    h.exec(&create_schedule("notice_refused")).await;
    let push: RowPushMsg = loop {
        let frame = next_of(&mut admin, SyncMessageType::RowPush)
            .await
            .expect("the admin session got the schedule notice");
        let push: RowPushMsg = frame.decode_body().expect("row push decodes");
        if push.collection == SCHEDULES && push.document_id.contains("notice_refused") {
            break push;
        }
    };

    let refusal = RowPushRejectMsg {
        collection: push.collection.clone(),
        document_id: push.document_id.clone(),
        sequence: push.sequence,
        peer_id: push.peer_id,
        refusal: RowPushRefusal::Malformed {
            detail: "the notice did not decode".into(),
        },
    };
    send(&mut admin, SyncMessageType::RowPushReject, &refusal).await;

    let resync = schedule_resync_holding(&mut admin, "notice_refused").await;
    assert!(
        resync.is_some(),
        "a refused notice drew no schedule resync holding it"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_principal_that_is_not_a_tenant_admin_gets_no_notice() {
    let h = Harness::start().await;
    let mut reader = h.session("notice_reader", &["readwrite"]).await;

    h.exec(&create_schedule("notice_hidden")).await;
    let refusal = RowPushRejectMsg {
        collection: SCHEDULES.into(),
        document_id: "notice_hidden".into(),
        sequence: 1,
        peer_id: 0,
        refusal: RowPushRefusal::Malformed {
            detail: "probe".into(),
        },
    };
    send(&mut reader, SyncMessageType::RowPushReject, &refusal).await;

    let feed = collect_quiet(&mut reader).await;
    assert!(
        !feed.pushed_collection(SCHEDULES),
        "a non-admin principal received a schedule notice"
    );
    let family_resyncs: Vec<&str> = feed
        .resyncs
        .iter()
        .map(|r| r.collection.as_str())
        .filter(|c| ["_alert_rules", "_retention_policies", SCHEDULES].contains(c))
        .collect();
    assert!(
        family_resyncs.is_empty(),
        "a non-admin principal received definition resyncs: {family_resyncs:?}"
    );
}
