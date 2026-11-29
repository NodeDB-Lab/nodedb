// SPDX-License-Identifier: BUSL-1.1

//! Every refused shape subscribe or resync gets a `ShapeSnapshotReject`.
//!
//! The reject names the shape and carries a refusal class:
//!
//! 1. A resync of a shape the session never subscribed is permanent.
//! 2. A resync that names no shape is permanent and carries the empty ID.
//! 3. A subscribe without a read grant is permanent.
//! 4. A resync after the read grant is revoked is permanent.
//! 5. A resync while the tenant is over its quota is retryable.

use nodedb::control::security::tenant::TenantQuota;
use nodedb_types::TenantId;
use nodedb_types::sync::wire::{
    ResyncReason, ResyncRequestMsg, ShapeRefusalClass, ShapeSnapshotRefusal,
    ShapeSnapshotRejectMsg, SyncMessageType,
};

use super::sync_push_support::{Harness, TENANT, Ws, next_of, send, subscribe};

fn resync_request(collection: &str, shape_id: &str) -> ResyncRequestMsg {
    ResyncRequestMsg {
        reason: ResyncReason::SequenceGap {
            expected: 1,
            received: 2,
        },
        from_mutation_id: 0,
        collection: collection.into(),
        shape_id: shape_id.into(),
    }
}

/// Send a resync request for `shape_id` and return the reject it draws.
async fn resync_reject(ws: &mut Ws, collection: &str, shape_id: &str) -> ShapeSnapshotRejectMsg {
    send(
        ws,
        SyncMessageType::ResyncRequest,
        &resync_request(collection, shape_id),
    )
    .await;
    next_of(ws, SyncMessageType::ShapeSnapshotReject)
        .await
        .unwrap_or_else(|| panic!("the resync of '{shape_id}' drew no reject"))
        .decode_body()
        .expect("snapshot reject decodes")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_resync_of_an_unknown_shape_is_refused_permanently() {
    let h = Harness::start().await;
    h.exec("CREATE COLLECTION refusal_unknown").await;
    let mut ws = h.session("refusal_unknown_user", &["readwrite"]).await;

    let reject = resync_reject(&mut ws, "refusal_unknown", "never_subscribed").await;

    assert_eq!(reject.shape_id, "never_subscribed");
    assert_eq!(reject.refusal, ShapeSnapshotRefusal::UnknownShape);
    assert_eq!(reject.class, ShapeRefusalClass::Permanent);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_resync_that_names_no_shape_is_refused_permanently() {
    let h = Harness::start().await;
    let mut ws = h.session("refusal_empty_user", &["readwrite"]).await;

    let reject = resync_reject(&mut ws, "", "").await;

    assert_eq!(reject.shape_id, "");
    assert_eq!(reject.class, ShapeRefusalClass::Permanent);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subscribe_without_a_read_grant_is_refused_permanently() {
    let h = Harness::start().await;
    h.exec("CREATE COLLECTION refusal_subscribe").await;
    h.exec("CREATE ROLE refusal_subscribe_role").await;
    let mut ws = h
        .session("refusal_subscribe_user", &["refusal_subscribe_role"])
        .await;

    let msg = nodedb::control::server::sync::shape::handler::ShapeSubscribeMsg {
        shape: nodedb_types::sync::shape::ShapeDefinition {
            shape_id: "denied".into(),
            tenant_id: TENANT as u32,
            shape_type: nodedb_types::sync::shape::ShapeType::Document {
                collection: "refusal_subscribe".into(),
                predicate: Vec::new(),
            },
            description: "refusal probe".into(),
            field_filter: Vec::new(),
        },
    };
    send(&mut ws, SyncMessageType::ShapeSubscribe, &msg).await;
    let reject: ShapeSnapshotRejectMsg = next_of(&mut ws, SyncMessageType::ShapeSnapshotReject)
        .await
        .expect("a refused subscribe draws a reject")
        .decode_body()
        .expect("snapshot reject decodes");

    assert_eq!(reject.shape_id, "denied");
    assert_eq!(reject.refusal, ShapeSnapshotRefusal::PermissionDenied);
    assert_eq!(reject.class, ShapeRefusalClass::Permanent);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_resync_after_the_grant_is_revoked_is_refused_permanently() {
    let h = Harness::start().await;
    h.exec("CREATE COLLECTION refusal_revoked").await;
    h.exec("CREATE ROLE refusal_revoked_role").await;
    h.exec("GRANT READ ON refusal_revoked TO refusal_revoked_role")
        .await;
    let mut ws = h
        .session("refusal_revoked_user", &["refusal_revoked_role"])
        .await;
    assert!(
        subscribe(&mut ws, "revoked", "refusal_revoked", Vec::new())
            .await
            .is_some(),
        "a subscribe under a read grant got no snapshot"
    );

    h.exec("REVOKE READ ON refusal_revoked FROM refusal_revoked_role")
        .await;
    let reject = resync_reject(&mut ws, "refusal_revoked", "revoked").await;

    assert_eq!(reject.shape_id, "revoked");
    assert_eq!(reject.class, ShapeRefusalClass::Permanent);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_resync_over_the_tenant_quota_is_retryable() {
    let h = Harness::start().await;
    h.exec("CREATE COLLECTION refusal_quota").await;
    let mut ws = h.session("refusal_quota_user", &["readwrite"]).await;
    assert!(
        subscribe(&mut ws, "quota", "refusal_quota", Vec::new())
            .await
            .is_some(),
        "a subscribe under the quota got no snapshot"
    );

    // One request held open fills a concurrency quota of one.
    let tenant = TenantId::new(TENANT);
    {
        let mut tenants = h.server.shared.tenants.lock().expect("tenant lock");
        tenants.set_quota(
            tenant,
            TenantQuota {
                max_concurrent_requests: 1,
                ..TenantQuota::default()
            },
        );
        tenants.request_start(tenant);
    }

    let reject = resync_reject(&mut ws, "refusal_quota", "quota").await;

    {
        let mut tenants = h.server.shared.tenants.lock().expect("tenant lock");
        tenants.request_end(tenant);
        tenants.clear_quota(tenant);
    }
    assert_eq!(reject.shape_id, "quota");
    assert_eq!(reject.refusal, ShapeSnapshotRefusal::QuotaExceeded);
    assert_eq!(reject.class, ShapeRefusalClass::Retryable);
}
