use super::*;

fn sample(stream: &str, group: &str) -> ConsumerGroupDef {
    ConsumerGroupDef {
        database_id: DatabaseId::DEFAULT,
        tenant_id: 1,
        name: group.into(),
        stream_name: stream.into(),
        owner: "admin".into(),
        created_at: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    }
}

#[test]
fn register_and_get() {
    let reg = GroupRegistry::new();
    reg.register(sample("orders_stream", "analytics"));
    assert!(
        reg.get(DatabaseId::DEFAULT, 1, "orders_stream", "analytics")
            .is_some()
    );
    assert!(
        reg.get(DatabaseId::DEFAULT, 1, "orders_stream", "nonexistent")
            .is_none()
    );
}

#[test]
fn list_for_stream() {
    let reg = GroupRegistry::new();
    reg.register(sample("s1", "g1"));
    reg.register(sample("s1", "g2"));
    reg.register(sample("s2", "g3"));

    let s1_groups = reg.list_for_stream(DatabaseId::DEFAULT, 1, "s1");
    assert_eq!(s1_groups.len(), 2);

    let s2_groups = reg.list_for_stream(DatabaseId::DEFAULT, 1, "s2");
    assert_eq!(s2_groups.len(), 1);
}

#[test]
fn unregister() {
    let reg = GroupRegistry::new();
    reg.register(sample("s", "g"));
    assert!(reg.unregister(DatabaseId::DEFAULT, 1, "s", "g"));
    assert!(!reg.unregister(DatabaseId::DEFAULT, 1, "s", "g"));
}

#[tokio::test]
async fn lifecycle_lock_survives_unregister_and_recreate() {
    let reg = GroupRegistry::new();
    let lock = reg.lifecycle_lock(DatabaseId::DEFAULT, 1, "s", "g");
    reg.register(sample("s", "g"));
    assert!(reg.unregister(DatabaseId::DEFAULT, 1, "s", "g"));
    reg.register(sample("s", "g"));
    assert!(Arc::ptr_eq(
        &lock,
        &reg.lifecycle_lock(DatabaseId::DEFAULT, 1, "s", "g")
    ));
}
