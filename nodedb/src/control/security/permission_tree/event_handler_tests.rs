use std::sync::Arc;

use super::*;
use crate::control::security::permission_tree::scope::TreeScope;
use crate::event::types::{EventSource, RowId, WriteOp};
use crate::types::{DatabaseId, Lsn, TenantId, VShardId};

const TENANT: u64 = 1;
const SCOPE: TreeScope = TreeScope {
    database_id: DatabaseId::DEFAULT,
    tenant_id: TENANT,
};

fn cache_with_tree_in(scope: TreeScope) -> Arc<tokio::sync::RwLock<PermissionCache>> {
    let def = sonic_rs::from_str(
        r#"{"resource_column":"id","graph_index":"docs_tree","permission_table":"grants"}"#,
    )
    .expect("tree def");
    let mut cache = PermissionCache::new();
    cache.register_tree_def(scope.collection("docs"), def);
    cache.progress_mut().install_reload(&[0]);
    Arc::new(tokio::sync::RwLock::new(cache))
}

fn cache_with_tree() -> Arc<tokio::sync::RwLock<PermissionCache>> {
    cache_with_tree_in(SCOPE)
}

fn grant_event(sequence: u64, op: WriteOp) -> WriteEvent {
    grant_event_in(DatabaseId::DEFAULT, sequence, op)
}

/// A grant row written to `grants` of `database_id`, as the Data Plane
/// emits it: the collection carries the database-qualified name.
fn grant_event_in(database_id: DatabaseId, sequence: u64, op: WriteOp) -> WriteEvent {
    let row = serde_json::json!({
        "resource_id": "d1",
        "grantee": "role_a",
        "level": "viewer",
        "inherited": false,
    });
    let body: Option<Arc<[u8]>> = Some(Arc::from(
        nodedb_types::json_to_msgpack(&row).expect("encode grant row"),
    ));
    let (new_value, old_value) = match op {
        WriteOp::Delete => (None, body),
        _ => (body, None),
    };
    WriteEvent {
        sequence,
        collection: Arc::from(
            nodedb_types::QualifiedCollection::new(database_id, "grants").as_str(),
        ),
        op,
        row_id: RowId::row(nodedb_types::RowIdentity::from_user_key("g1")),
        lsn: Lsn::new(sequence),
        record: None,
        database_id,
        tenant_id: TenantId::new(TENANT),
        vshard_id: VShardId::new(0),
        source: EventSource::User,
        new_value,
        old_value,
        system_time_ms: None,
        valid_time_ms: None,
        valid_interval: None,
        user_id: None,
        statement_digest: None,
        commit_hlc: Some(crate::event::test_utils::test_commit_hlc()),
        image_fault: None,
    }
}

#[tokio::test]
async fn grant_event_applies_after_a_held_read_lock_is_released() {
    let cache = cache_with_tree();
    let notify = Arc::new(tokio::sync::Notify::new());
    let version_before = cache.read().await.tenant_version(TENANT);
    let reader = cache.read().await;

    let apply = {
        let cache = Arc::clone(&cache);
        let notify = Arc::clone(&notify);
        tokio::spawn(async move {
            apply_ring_events(0, &[grant_event(1, WriteOp::Insert)], &cache, &notify).await
        })
    };
    tokio::task::yield_now().await;
    assert!(!apply.is_finished(), "the update waits for the reader");
    drop(reader);
    apply.await.expect("apply task");

    let guard = cache.read().await;
    assert_eq!(
        guard.get_grant(SCOPE, "d1", "role_a"),
        Some(("viewer", false))
    );
    assert_eq!(guard.tenant_version(TENANT), version_before + 1);
    assert!(guard.progress().caught_up(&[1]));
}

/// An event a reload already covers is not applied again: the ring can
/// have dropped a later write to the same row.
#[tokio::test]
async fn an_event_covered_by_a_reload_is_not_applied_again() {
    let cache = cache_with_tree();
    let notify = tokio::sync::Notify::new();
    cache.write().await.progress_mut().install_reload(&[2]);

    apply_ring_events(0, &[grant_event(2, WriteOp::Insert)], &cache, &notify).await;
    assert!(
        cache
            .read()
            .await
            .get_grant(SCOPE, "d1", "role_a")
            .is_none()
    );

    apply_ring_events(0, &[grant_event(3, WriteOp::Insert)], &cache, &notify).await;
    let guard = cache.read().await;
    assert!(guard.get_grant(SCOPE, "d1", "role_a").is_some());
    assert!(guard.progress().caught_up(&[3]));
}

/// A gap in the ring leaves the core behind even though later events
/// apply.
#[tokio::test]
async fn a_dropped_event_leaves_the_core_behind() {
    let cache = cache_with_tree();
    let notify = tokio::sync::Notify::new();
    apply_ring_events(
        0,
        &[
            grant_event(1, WriteOp::Insert),
            grant_event(3, WriteOp::Delete),
        ],
        &cache,
        &notify,
    )
    .await;
    let guard = cache.read().await;
    assert!(guard.get_grant(SCOPE, "d1", "role_a").is_none());
    assert!(!guard.progress().caught_up(&[3]));
    assert!(guard.progress().needs_reload_for(&[3]));
}

/// A grant written in a named database updates that database's tree
/// only, and the same table name in another database updates nothing.
#[tokio::test]
async fn a_grant_event_applies_to_its_own_database_only() {
    let db1 = TreeScope::new(DatabaseId::new(7), TENANT);
    let db2 = TreeScope::new(DatabaseId::new(8), TENANT);
    let cache = cache_with_tree_in(db1);
    let notify = tokio::sync::Notify::new();

    apply_ring_events(
        0,
        &[grant_event_in(db2.database_id, 1, WriteOp::Insert)],
        &cache,
        &notify,
    )
    .await;
    assert!(cache.read().await.get_grant(db1, "d1", "role_a").is_none());
    assert!(cache.read().await.get_grant(db2, "d1", "role_a").is_none());

    apply_ring_events(
        0,
        &[grant_event_in(db1.database_id, 2, WriteOp::Insert)],
        &cache,
        &notify,
    )
    .await;
    let guard = cache.read().await;
    assert_eq!(
        guard.get_grant(db1, "d1", "role_a"),
        Some(("viewer", false))
    );
    assert!(guard.get_grant(db2, "d1", "role_a").is_none());
    assert!(guard.get_grant(SCOPE, "d1", "role_a").is_none());
}

#[tokio::test]
async fn update_clearing_parent_id_removes_stale_edge_and_bulk_marks_reload() {
    let cache = cache_with_tree();
    let notify = Arc::new(tokio::sync::Notify::new());
    let make_doc = |sequence: u64, op: WriteOp, row: serde_json::Value| WriteEvent {
        sequence,
        collection: Arc::from(
            nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "docs").as_str(),
        ),
        op,
        row_id: RowId::row(nodedb_types::RowIdentity::from_user_key("d1")),
        lsn: Lsn::new(sequence),
        record: None,
        database_id: DatabaseId::DEFAULT,
        tenant_id: TenantId::new(TENANT),
        vshard_id: VShardId::new(0),
        source: EventSource::User,
        new_value: Some(Arc::from(
            nodedb_types::json_to_msgpack(&row).expect("encode doc row"),
        )),
        old_value: None,
        system_time_ms: None,
        valid_time_ms: None,
        valid_interval: None,
        user_id: None,
        statement_digest: None,
        commit_hlc: Some(crate::event::test_utils::test_commit_hlc()),
        image_fault: None,
    };

    apply_ring_events(
        0,
        &[make_doc(
            1,
            WriteOp::Insert,
            serde_json::json!({"id": "child", "parent_id": "root"}),
        )],
        &cache,
        &notify,
    )
    .await;
    assert_eq!(cache.read().await.get_parent(SCOPE, "child"), Some("root"));

    apply_ring_events(
        0,
        &[make_doc(
            2,
            WriteOp::Update,
            serde_json::json!({"id": "child", "parent_id": null}),
        )],
        &cache,
        &notify,
    )
    .await;
    assert_eq!(cache.read().await.get_parent(SCOPE, "child"), None);

    apply_ring_events(
        0,
        &[make_doc(
            3,
            WriteOp::BulkInsert { count: 5 },
            serde_json::json!({}),
        )],
        &cache,
        &notify,
    )
    .await;
    assert!(cache.read().await.progress().is_stale());

    cache.write().await.progress_mut().install_reload(&[3]);
    assert!(!cache.read().await.progress().is_stale());

    apply_ring_events(
        0,
        &[make_doc(
            4,
            WriteOp::BulkDelete { count: 2 },
            serde_json::json!({}),
        )],
        &cache,
        &notify,
    )
    .await;
    assert!(cache.read().await.progress().is_stale());
}
