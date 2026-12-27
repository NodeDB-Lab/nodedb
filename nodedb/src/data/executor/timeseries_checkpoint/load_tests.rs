use super::*;

#[test]
fn enumerate_walks_database_tenant_collection() {
    let dir = tempfile::tempdir().expect("tempdir");
    let ts_root = dir.path().join("ts");
    std::fs::create_dir_all(ts_root.join("0").join("1").join("metrics")).expect("mkdir");
    std::fs::create_dir_all(ts_root.join("0").join("2").join("events")).expect("mkdir");
    // A non-numeric level is not this engine's layout and must be skipped
    // rather than mis-attributed to some tenant.
    std::fs::create_dir_all(ts_root.join("not-a-db").join("1").join("x")).expect("mkdir");

    let mut found = enumerate_ts_collections(&ts_root).expect("enumerate");
    found.sort_by_key(|entry| (entry.1.as_u64(), entry.2.clone()));
    assert_eq!(
        found,
        vec![
            (DatabaseId::new(0), TenantId::new(1), "metrics".to_string()),
            (DatabaseId::new(0), TenantId::new(2), "events".to_string()),
        ]
    );
}

/// A non-default database's collection directory sits under its database
/// id, and enumerates under its qualified name.
#[test]
fn enumerate_yields_qualified_collections_of_a_non_default_database() {
    let dir = tempfile::tempdir().expect("tempdir");
    let ts_root = dir.path().join("ts");
    let qualified = ts_root.join("1025").join("1").join("1025");
    std::fs::create_dir_all(qualified.join("metrics")).expect("mkdir");

    let found = enumerate_ts_collections(&ts_root).expect("enumerate");
    assert_eq!(
        found,
        vec![(
            DatabaseId::new(1025),
            TenantId::new(1),
            "1025/metrics".to_string()
        )]
    );
}

/// A partition directory with no `partition.meta` never reached its commit
/// point. Restoring it would register a partition whose columns may be
/// missing or half-written.
#[test]
fn uncommitted_partition_directory_is_ignored() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::create_dir_all(dir.path().join("ts-1_2")).expect("mkdir");
    let registry = read_registry(dir.path(), None).expect("read registry");
    assert_eq!(registry.partition_count(), 0);
}

/// A committed partition whose meta cannot be decoded is corruption of state
/// this core is about to claim is durable. Skipping it quietly would leave
/// the collection short of rows AND leave its records un-gated.
#[test]
fn corrupt_partition_meta_is_an_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let part = dir.path().join("ts-1_2");
    std::fs::create_dir_all(&part).expect("mkdir");
    std::fs::write(part.join("partition.meta"), b"{ not json").expect("write meta");
    assert!(
        read_registry(dir.path(), None).is_err(),
        "an undecodable committed meta must surface, not be skipped"
    );
}

/// The boot-time entry point must surface the same corruption, not just
/// the inner `read_registry` helper: a committed `partition.meta` this
/// core is about to claim is durable, but cannot decode, must abort the
/// whole boot rather than silently leave the collection un-registered
/// (and so un-gated against replay duplicating its rows).
#[test]
fn load_ts_registries_is_fail_stop_on_a_corrupt_partition_meta() {
    use std::sync::Arc;

    use nodedb_bridge::buffer::RingBuffer;

    use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};

    let dir = tempfile::tempdir().expect("tempdir");
    let part = dir
        .path()
        .join("ts")
        .join("0")
        .join("1")
        .join("metrics")
        .join("ts-1_2");
    std::fs::create_dir_all(&part).expect("mkdir");
    std::fs::write(part.join("partition.meta"), b"{ not json").expect("write meta");

    let (req_tx, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
    let (resp_tx, _resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
    drop(req_tx); // no requests are dispatched in this test
    let mut core = CoreLoop::open(
        crate::data::executor::core_loop::CoreOpenParams::unencrypted(
            0,
            req_rx,
            resp_tx,
            dir.path(),
            Arc::new(nodedb_types::OrdinalClock::new()),
            crate::data::executor::core_loop::test_governor(),
        ),
    )
    .expect("CoreLoop::open");

    assert!(
        core.load_ts_registries().is_err(),
        "a committed but undecodable partition.meta must fail the boot, not \
         be logged and skipped"
    );
}
