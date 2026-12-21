use super::*;

fn open_registry() -> (tempfile::TempDir, SyncProducerRegistry) {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(SystemCatalog::open(&dir.path().join("system.redb")).unwrap());
    let reg = SyncProducerRegistry::open(catalog).unwrap();
    (dir, reg)
}

#[test]
fn register_returns_nonzero_producer_id() {
    let (_dir, reg) = open_registry();
    let r = reg
        .register("device-1", 42, 99, 0, 1_700_000_000_000)
        .unwrap();
    assert!(r.producer_id > 0, "producer_id must be > 0");
}

#[test]
fn get_after_register_returns_same_record() {
    let (_dir, reg) = open_registry();
    let created = reg
        .register("device-1", 42, 99, 0, 1_700_000_000_000)
        .unwrap();
    let loaded = reg.get("device-1").unwrap().unwrap();
    assert_eq!(loaded.producer_id, created.producer_id);
    assert_eq!(loaded.tenant_id, 42);
    assert_eq!(loaded.current_epoch, 0);
    assert_eq!(loaded.created_ms, 1_700_000_000_000);
}

#[test]
fn get_unknown_lite_id_returns_none() {
    let (_dir, reg) = open_registry();
    assert!(reg.get("nobody").unwrap().is_none());
}

#[test]
fn distinct_lite_ids_get_distinct_producer_ids() {
    let (_dir, reg) = open_registry();
    let a = reg.register("device-a", 1, 99, 0, 0).unwrap();
    let b = reg.register("device-b", 1, 99, 0, 0).unwrap();
    assert_ne!(
        a.producer_id, b.producer_id,
        "each lite_id must get a unique producer_id"
    );
}

#[test]
fn producer_ids_are_monotonically_increasing() {
    let (_dir, reg) = open_registry();
    let ids: Vec<u64> = (0..20)
        .map(|i| {
            reg.register(&format!("device-{i}"), 1, 99, 0, 0)
                .unwrap()
                .producer_id
        })
        .collect();
    for w in ids.windows(2) {
        assert!(w[1] > w[0], "producer_ids must be monotonic");
    }
}

#[test]
fn fence_advances_epoch() {
    let (_dir, reg) = open_registry();
    reg.register("device-1", 1, 99, 0, 0).unwrap();
    reg.fence("device-1", 5).unwrap();
    let loaded = reg.get("device-1").unwrap().unwrap();
    assert_eq!(loaded.current_epoch, 5);
}

#[test]
fn fence_unknown_lite_id_errors() {
    let (_dir, reg) = open_registry();
    let err = reg.fence("nobody", 1).unwrap_err();
    assert!(
        matches!(err, crate::Error::BadRequest { .. }),
        "expected BadRequest, got {err:?}"
    );
}

#[test]
fn registrations_survive_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("system.redb");

    let producer_id = {
        let catalog = Arc::new(SystemCatalog::open(&path).unwrap());
        let reg = SyncProducerRegistry::open(catalog).unwrap();
        let r = reg.register("device-1", 7, 99, 0, 12345).unwrap();
        reg.fence("device-1", 3).unwrap();
        r.producer_id
    };

    let catalog = Arc::new(SystemCatalog::open(&path).unwrap());
    let reg = SyncProducerRegistry::open(catalog).unwrap();
    let loaded = reg.get("device-1").unwrap().unwrap();
    assert_eq!(loaded.producer_id, producer_id);
    assert_eq!(loaded.current_epoch, 3);
    assert_eq!(loaded.tenant_id, 7);
}

#[test]
fn allocator_hwm_persists_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("system.redb");

    {
        let catalog = Arc::new(SystemCatalog::open(&path).unwrap());
        let reg = SyncProducerRegistry::open(catalog).unwrap();
        reg.register("d1", 1, 99, 0, 0).unwrap();
        reg.register("d2", 1, 99, 0, 0).unwrap();
    }

    // On reopen the allocator must start above the previous hwm so ids
    // from the new session never collide with ids from the first session.
    let catalog = Arc::new(SystemCatalog::open(&path).unwrap());
    let reg = SyncProducerRegistry::open(catalog).unwrap();
    let r = reg.register("d3", 1, 99, 0, 0).unwrap();
    assert!(
        r.producer_id > 2,
        "post-restart ids must be above pre-crash hwm"
    );
}

#[test]
fn apply_register_writes_row_and_advances_hwm() {
    // Mirror a follower applying a replicated registration: the row is
    // written verbatim (leader-assigned producer_id), and the allocator
    // hwm advances so a future local allocation never reissues the id.
    let (_dir, reg) = open_registry();
    reg.apply_register("device-x", 42, 7, 99, 3, 1_700_000_000_000)
        .unwrap();

    let loaded = reg.get("device-x").unwrap().unwrap();
    assert_eq!(loaded.producer_id, 42);
    assert_eq!(loaded.current_epoch, 3);
    assert_eq!(loaded.tenant_id, 7);

    // A subsequent local allocation must be strictly above the applied id.
    let next = reg.register("device-y", 7, 99, 0, 0).unwrap();
    assert!(
        next.producer_id > 42,
        "local allocation must not reissue an applied producer_id"
    );
}

#[test]
fn apply_register_rejects_conflicting_owner_and_preserves_first_row() {
    let (_dir, reg) = open_registry();
    reg.apply_register("device-x", 42, 7, 99, 3, 100).unwrap();
    let error = reg
        .apply_register("device-x", 43, 8, 100, 3, 101)
        .unwrap_err();
    assert!(matches!(error, crate::Error::BadRequest { .. }));
    let loaded = reg.get("device-x").unwrap().unwrap();
    assert_eq!(loaded.producer_id, 42);
    assert_eq!(loaded.tenant_id, 7);
    assert_eq!(loaded.user_id, 99);
}

#[test]
fn atomic_registration_rejects_cross_principal_reuse() {
    let (_dir, reg) = open_registry();
    let (first, created) = reg.get_or_register("device-x", 7, 99, 3, 100).unwrap();
    assert!(created);
    let error = reg.get_or_register("device-x", 8, 100, 3, 101).unwrap_err();
    assert!(matches!(error, crate::Error::BadRequest { .. }));
    assert_eq!(reg.get("device-x").unwrap().unwrap(), first);
}

#[test]
fn local_registration_and_raft_apply_cannot_overwrite_each_other() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(SystemCatalog::open(&dir.path().join("system.redb")).unwrap());
    let reg = Arc::new(SyncProducerRegistry::open(catalog).unwrap());
    let barrier = Arc::new(std::sync::Barrier::new(3));

    let local = {
        let reg = Arc::clone(&reg);
        let barrier = Arc::clone(&barrier);
        std::thread::spawn(move || {
            barrier.wait();
            reg.get_or_register("raced-device", 7, 70, 1, 100)
        })
    };
    let replicated = {
        let reg = Arc::clone(&reg);
        let barrier = Arc::clone(&barrier);
        std::thread::spawn(move || {
            barrier.wait();
            reg.apply_register("raced-device", 900, 8, 80, 1, 101)
        })
    };
    barrier.wait();
    let local = local.join().unwrap();
    let replicated = replicated.join().unwrap();
    assert_ne!(local.is_ok(), replicated.is_ok());

    let stored = reg.get("raced-device").unwrap().unwrap();
    if local.is_ok() {
        assert_eq!((stored.tenant_id, stored.user_id), (7, 70));
    } else {
        assert_eq!((stored.tenant_id, stored.user_id), (8, 80));
        assert_eq!(stored.producer_id, 900);
    }
}

#[test]
fn apply_register_is_idempotent() {
    let (_dir, reg) = open_registry();
    reg.apply_register("device-x", 42, 7, 99, 3, 100).unwrap();
    // Duplicate / reordered delivery re-applies identical state.
    reg.apply_register("device-x", 42, 7, 99, 3, 100).unwrap();
    let loaded = reg.get("device-x").unwrap().unwrap();
    assert_eq!(loaded.producer_id, 42);
    assert_eq!(loaded.current_epoch, 3);
}

#[test]
fn failed_fence_retry_converges_follower_before_failover() {
    let (_leader_dir, leader) = open_registry();
    let (_follower_dir, follower) = open_registry();

    leader
        .apply_register("device-x", 42, 7, 99, 3, 100)
        .unwrap();
    follower
        .apply_register("device-x", 42, 7, 99, 3, 100)
        .unwrap();

    // The leader persisted epoch 9 locally, but its first fence proposal
    // failed before reaching the follower.
    leader.fence("device-x", 9).unwrap();
    assert_eq!(leader.get("device-x").unwrap().unwrap().current_epoch, 9);
    assert_eq!(follower.get("device-x").unwrap().unwrap().current_epoch, 3);

    // A retry replays the identical registration and then the max-wins
    // fence. The follower is safe to become leader only after both apply.
    follower
        .apply_register("device-x", 42, 7, 99, 9, 100)
        .unwrap();
    assert_eq!(follower.get("device-x").unwrap().unwrap().current_epoch, 3);
    follower.apply_fence("device-x", 9).unwrap();
    assert_eq!(follower.get("device-x").unwrap().unwrap().current_epoch, 9);
}

#[test]
fn apply_fence_is_max_wins() {
    let (_dir, reg) = open_registry();
    reg.apply_register("device-x", 42, 7, 99, 5, 100).unwrap();

    // A lower epoch is ignored (out-of-order delivery cannot regress).
    reg.apply_fence("device-x", 3).unwrap();
    assert_eq!(reg.get("device-x").unwrap().unwrap().current_epoch, 5);

    // A higher epoch advances the fence.
    reg.apply_fence("device-x", 9).unwrap();
    assert_eq!(reg.get("device-x").unwrap().unwrap().current_epoch, 9);
}

#[test]
fn apply_fence_missing_registration_is_noop() {
    let (_dir, reg) = open_registry();
    // A fence whose register entry has not yet applied is tolerated.
    reg.apply_fence("never-registered", 4).unwrap();
    assert!(reg.get("never-registered").unwrap().is_none());
}
