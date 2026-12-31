use std::sync::Arc;

use super::*;
use crate::event::types::{EdgeEndpoints, EventSource, RowId};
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
        new_value,
        old_value,
        ..row_event(database_id, "grants", sequence, op, None, None)
    }
}

/// The MessagePack image of `row`, as the Data Plane renders it.
fn image(row: &serde_json::Value) -> Arc<[u8]> {
    Arc::from(nodedb_types::json_to_msgpack(row).expect("encode row image"))
}

/// A write to one row of `collection` with the given images.
fn row_event(
    database_id: DatabaseId,
    collection: &str,
    sequence: u64,
    op: WriteOp,
    old: Option<&serde_json::Value>,
    new: Option<&serde_json::Value>,
) -> WriteEvent {
    WriteEvent {
        sequence,
        collection: Arc::from(
            nodedb_types::QualifiedCollection::new(database_id, collection).as_str(),
        ),
        op,
        row_id: RowId::row(nodedb_types::RowIdentity::from_user_key("g1")),
        lsn: Lsn::new(sequence),
        record: None,
        database_id,
        tenant_id: TenantId::new(TENANT),
        vshard_id: VShardId::new(0),
        source: EventSource::User,
        new_value: new.map(image),
        old_value: old.map(image),
        system_time_ms: None,
        valid_time_ms: None,
        valid_interval: None,
        user_id: None,
        statement_digest: None,
        commit_hlc: Some(crate::event::test_utils::test_commit_hlc()),
        image_fault: None,
        crdt_bytes: Vec::new(),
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

/// Apply one write to `collection` of the default database.
async fn apply_row(
    cache: &Arc<tokio::sync::RwLock<PermissionCache>>,
    collection: &str,
    sequence: u64,
    op: WriteOp,
    old: Option<serde_json::Value>,
    new: Option<serde_json::Value>,
) {
    let event = row_event(
        DatabaseId::DEFAULT,
        collection,
        sequence,
        op,
        old.as_ref(),
        new.as_ref(),
    );
    apply_ring_events(0, &[event], cache, &tokio::sync::Notify::new()).await;
}

fn grant_row(resource: &str, grantee: &str, level: Option<&str>) -> serde_json::Value {
    serde_json::json!({
        "resource_id": resource,
        "grantee": grantee,
        "level": level,
        "inherited": false,
    })
}

/// A cache that holds the grant `(d1, role_a) = viewer`.
async fn cache_with_grant() -> Arc<tokio::sync::RwLock<PermissionCache>> {
    let cache = cache_with_tree();
    apply_row(
        &cache,
        "grants",
        1,
        WriteOp::Insert,
        None,
        Some(grant_row("d1", "role_a", Some("viewer"))),
    )
    .await;
    assert_eq!(
        cache.read().await.get_grant(SCOPE, "d1", "role_a"),
        Some(("viewer", false))
    );
    cache
}

/// Update the row of [`cache_with_grant`] to `new`.
async fn update_grant(cache: &Arc<tokio::sync::RwLock<PermissionCache>>, new: serde_json::Value) {
    let old = grant_row("d1", "role_a", Some("viewer"));
    apply_row(cache, "grants", 2, WriteOp::Update, Some(old), Some(new)).await;
}

/// The cache follows an updated grant row to its new level.
#[tokio::test]
async fn an_update_of_the_level_replaces_the_grant() {
    let cache = cache_with_grant().await;
    update_grant(&cache, grant_row("d1", "role_a", Some("editor"))).await;
    let guard = cache.read().await;
    assert_eq!(
        guard.get_grant(SCOPE, "d1", "role_a"),
        Some(("editor", false))
    );
    assert!(!guard.progress().is_stale());
}

/// The cache follows an updated grant row to its new resource.
#[tokio::test]
async fn an_update_of_the_resource_moves_the_grant() {
    let cache = cache_with_grant().await;
    update_grant(&cache, grant_row("d2", "role_a", Some("viewer"))).await;
    let guard = cache.read().await;
    assert_eq!(guard.get_grant(SCOPE, "d1", "role_a"), None);
    assert_eq!(
        guard.get_grant(SCOPE, "d2", "role_a"),
        Some(("viewer", false))
    );
    assert!(!guard.progress().is_stale());
}

/// The cache follows an updated grant row to its new grantee.
#[tokio::test]
async fn an_update_of_the_grantee_moves_the_grant() {
    let cache = cache_with_grant().await;
    update_grant(&cache, grant_row("d1", "role_b", Some("viewer"))).await;
    let guard = cache.read().await;
    assert_eq!(guard.get_grant(SCOPE, "d1", "role_a"), None);
    assert_eq!(
        guard.get_grant(SCOPE, "d1", "role_b"),
        Some(("viewer", false))
    );
}

/// The cache follows an updated grant row that gives no grant.
#[tokio::test]
async fn an_update_that_clears_the_level_removes_the_grant() {
    let cache = cache_with_grant().await;
    let version_before = cache.read().await.tenant_version(TENANT);
    update_grant(&cache, grant_row("d1", "role_a", None)).await;
    let guard = cache.read().await;
    assert_eq!(guard.get_grant(SCOPE, "d1", "role_a"), None);
    assert_eq!(guard.tenant_version(TENANT), version_before + 1);
    assert!(!guard.progress().is_stale());
}

/// An update whose old row is absent does not say which grant it replaces.
#[tokio::test]
async fn an_update_without_its_old_row_marks_a_reload() {
    let cache = cache_with_grant().await;
    let version_before = cache.read().await.tenant_version(TENANT);
    apply_row(
        &cache,
        "grants",
        2,
        WriteOp::Update,
        None,
        Some(grant_row("d2", "role_a", Some("viewer"))),
    )
    .await;
    let guard = cache.read().await;
    assert!(guard.progress().is_stale());
    assert_eq!(guard.tenant_version(TENANT), version_before + 1);
}

/// A delete whose old row is absent does not say which grant it drops.
#[tokio::test]
async fn a_delete_without_its_old_row_marks_a_reload() {
    let cache = cache_with_grant().await;
    let version_before = cache.read().await.tenant_version(TENANT);
    apply_row(&cache, "grants", 2, WriteOp::Delete, None, None).await;
    let guard = cache.read().await;
    assert!(guard.progress().is_stale());
    assert_eq!(guard.tenant_version(TENANT), version_before + 1);
}

/// An insert whose new row is absent does not say which grant it gives.
#[tokio::test]
async fn an_insert_without_its_new_row_marks_a_reload() {
    let cache = cache_with_grant().await;
    let version_before = cache.read().await.tenant_version(TENANT);
    apply_row(&cache, "grants", 2, WriteOp::Insert, None, None).await;
    let guard = cache.read().await;
    assert!(guard.progress().is_stale());
    assert_eq!(guard.tenant_version(TENANT), version_before + 1);
}

/// An old image that does not decode is treated as an absent one.
#[tokio::test]
async fn an_update_with_an_undecodable_old_row_marks_a_reload() {
    let cache = cache_with_grant().await;
    let new = grant_row("d2", "role_a", Some("viewer"));
    let event = WriteEvent {
        // A map header that promises one entry, with no entry behind it.
        old_value: Some(Arc::from([0x81u8].as_slice())),
        ..row_event(
            DatabaseId::DEFAULT,
            "grants",
            2,
            WriteOp::Update,
            None,
            Some(&new),
        )
    };
    apply_ring_events(0, &[event], &cache, &tokio::sync::Notify::new()).await;
    assert!(cache.read().await.progress().is_stale());
}

/// The cache follows an updated resource row to its new `id`.
#[tokio::test]
async fn an_update_of_the_id_moves_the_edge() {
    let cache = cache_with_tree();
    let before = serde_json::json!({"id": "child", "parent_id": "root"});
    let after = serde_json::json!({"id": "renamed", "parent_id": "root"});
    apply_row(
        &cache,
        "docs",
        1,
        WriteOp::Insert,
        None,
        Some(before.clone()),
    )
    .await;
    apply_row(
        &cache,
        "docs",
        2,
        WriteOp::Update,
        Some(before),
        Some(after),
    )
    .await;
    let guard = cache.read().await;
    assert_eq!(guard.get_parent(SCOPE, "child"), None);
    assert_eq!(guard.get_parent(SCOPE, "renamed"), Some("root"));
}

#[tokio::test]
async fn update_clearing_parent_id_removes_stale_edge_and_bulk_marks_reload() {
    let cache = cache_with_tree();
    let before = serde_json::json!({"id": "child", "parent_id": "root"});
    let after = serde_json::json!({"id": "child", "parent_id": null});

    apply_row(
        &cache,
        "docs",
        1,
        WriteOp::Insert,
        None,
        Some(before.clone()),
    )
    .await;
    assert_eq!(cache.read().await.get_parent(SCOPE, "child"), Some("root"));

    apply_row(
        &cache,
        "docs",
        2,
        WriteOp::Update,
        Some(before),
        Some(after),
    )
    .await;
    assert_eq!(cache.read().await.get_parent(SCOPE, "child"), None);
    assert!(!cache.read().await.progress().is_stale());

    let bulk_insert = WriteOp::BulkInsert { count: 5 };
    apply_row(&cache, "docs", 3, bulk_insert, None, None).await;
    assert!(cache.read().await.progress().is_stale());

    cache.write().await.progress_mut().install_reload(&[3]);
    assert!(!cache.read().await.progress().is_stale());

    let bulk_delete = WriteOp::BulkDelete { count: 2 };
    apply_row(&cache, "docs", 4, bulk_delete, None, None).await;
    assert!(cache.read().await.progress().is_stale());
}

/// Apply one graph edge write on `collection`, with the images the Data
/// Plane gives it.
async fn apply_graph_edge(
    cache: &Arc<tokio::sync::RwLock<PermissionCache>>,
    collection: &str,
    sequence: u64,
    op: WriteOp,
    new_value: Option<Arc<[u8]>>,
) {
    let event = WriteEvent {
        row_id: RowId::edge(
            EdgeEndpoints {
                src: "a",
                src_surrogate: nodedb_types::Surrogate::new(1),
                dst: "b",
                dst_surrogate: nodedb_types::Surrogate::new(2),
            },
            "links",
        ),
        new_value,
        ..row_event(DatabaseId::DEFAULT, collection, sequence, op, None, None)
    };
    apply_ring_events(0, &[event], cache, &tokio::sync::Notify::new()).await;
}

/// A graph edge is not a row, so its missing or empty image asks for no reload.
#[tokio::test]
async fn a_graph_edge_without_properties_marks_no_reload() {
    for (op, image) in [
        (WriteOp::Delete, None),
        (WriteOp::Insert, Some(Arc::from([0u8; 0].as_slice()))),
    ] {
        let cache = cache_with_tree();
        let version_before = cache.read().await.tenant_version(TENANT);
        apply_graph_edge(&cache, "docs", 1, op, image).await;
        let guard = cache.read().await;
        assert!(!guard.progress().is_stale(), "{op:?}");
        assert_eq!(guard.tenant_version(TENANT), version_before, "{op:?}");
    }
}

/// The cache holds what the rows say. Edge properties are not a row.
#[tokio::test]
async fn graph_edge_properties_are_not_read_as_a_row() {
    let cache = cache_with_grant().await;
    let hierarchy = serde_json::json!({"id": "child", "parent_id": "root"});
    apply_graph_edge(&cache, "docs", 2, WriteOp::Insert, Some(image(&hierarchy))).await;
    let grant = grant_row("d2", "role_a", Some("viewer"));
    apply_graph_edge(&cache, "grants", 3, WriteOp::Insert, Some(image(&grant))).await;
    let guard = cache.read().await;
    assert_eq!(guard.get_parent(SCOPE, "child"), None);
    assert_eq!(guard.get_grant(SCOPE, "d2", "role_a"), None);
}
