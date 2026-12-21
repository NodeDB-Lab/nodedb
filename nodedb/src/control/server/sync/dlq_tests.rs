use super::*;

fn make_device() -> DeviceMetadata {
    DeviceMetadata {
        client_version: "0.1.0".into(),
        remote_addr: "10.0.0.1:5555".into(),
        peer_id: 99,
    }
}

/// Create default params, caller overrides specific fields.
fn default_params() -> DlqEnqueueParams {
    DlqEnqueueParams {
        session_id: "s1".into(),
        tenant_id: 1,
        username: "alice".into(),
        collection: "orders".into(),
        document_id: "o1".into(),
        mutation_id: 1,
        peer_id: 1,
        delta: vec![],
        violation_type: ViolationType::PermissionDenied,
        compensation: None,
        device_metadata: make_device(),
    }
}

#[test]
fn enqueue_and_retrieve() {
    let mut dlq = SyncDlq::new(DlqConfig::default());

    let id = dlq.enqueue(DlqEnqueueParams {
        session_id: "sess-1".into(),
        mutation_id: 42,
        delta: vec![1, 2, 3],
        compensation: Some(CompensationHint::PermissionDenied),
        ..default_params()
    });

    assert_eq!(id, 1);
    assert_eq!(dlq.total_entries(), 1);
    assert_eq!(dlq.unresolved_entries(), 1);

    let entries = dlq.entries_for_collection(1, "orders");
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].session_id, "sess-1");
    assert_eq!(entries[0].username, "alice");
    assert_eq!(entries[0].mutation_id, 42);
}

#[test]
fn resolve_entry() {
    let mut dlq = SyncDlq::new(DlqConfig::default());

    let id = dlq.enqueue(DlqEnqueueParams {
        username: "bob".into(),
        collection: "users".into(),
        document_id: "u1".into(),
        violation_type: ViolationType::RateLimited,
        ..default_params()
    });

    assert!(dlq.resolve_entry(id));
    assert_eq!(dlq.unresolved_entries(), 0);
    assert_eq!(dlq.total_resolved(), 1);

    let entries = dlq.entries_for_collection(1, "users");
    assert!(entries.is_empty());
}

#[test]
fn capacity_eviction() {
    let config = DlqConfig {
        max_entries_per_collection: 3,
        ..Default::default()
    };
    let mut dlq = SyncDlq::new(config);

    for i in 0..5 {
        dlq.enqueue(DlqEnqueueParams {
            document_id: format!("o{i}"),
            mutation_id: i,
            ..default_params()
        });
    }

    assert_eq!(dlq.total_entries(), 3);
    let entries = dlq.entries_for_collection(1, "orders");
    assert_eq!(entries[0].document_id, "o2");
}

#[test]
fn expiry_sweep_drop() {
    let config = DlqConfig {
        max_entries_per_collection: 100,
        default_policy: DlqExpiryPolicy {
            ttl_secs: 0,
            expiry_action: DlqExpiryAction::Drop,
        },
    };
    let mut dlq = SyncDlq::new(config);
    dlq.enqueue(default_params());

    let expired = dlq.sweep_expired();
    assert_eq!(expired.len(), 1);
    assert_eq!(expired[0].action, DlqExpiryAction::Drop);
    assert_eq!(dlq.total_entries(), 0);
    assert_eq!(dlq.total_expired(), 1);
}

#[test]
fn expiry_sweep_escalate() {
    let mut dlq = SyncDlq::new(DlqConfig::default());
    dlq.set_expiry_policy(
        1,
        "critical",
        DlqExpiryPolicy {
            ttl_secs: 0,
            expiry_action: DlqExpiryAction::Escalate,
        },
    );

    dlq.enqueue(DlqEnqueueParams {
        collection: "critical".into(),
        document_id: "c1".into(),
        delta: vec![1, 2, 3],
        violation_type: ViolationType::UniqueViolation {
            field: "email".into(),
            value: "a@b.com".into(),
        },
        compensation: Some(CompensationHint::UniqueViolation {
            field: "email".into(),
            conflicting_value: "a@b.com".into(),
        }),
        ..default_params()
    });

    let expired = dlq.sweep_expired();
    assert_eq!(expired.len(), 1);
    assert_eq!(expired[0].action, DlqExpiryAction::Escalate);
}

#[test]
fn non_expired_entries_survive_sweep() {
    let config = DlqConfig {
        max_entries_per_collection: 100,
        default_policy: DlqExpiryPolicy {
            ttl_secs: 3600,
            expiry_action: DlqExpiryAction::Drop,
        },
    };
    let mut dlq = SyncDlq::new(config);
    dlq.enqueue(default_params());

    let expired = dlq.sweep_expired();
    assert!(expired.is_empty());
    assert_eq!(dlq.total_entries(), 1);
}

#[test]
fn resolved_entries_not_expired() {
    let config = DlqConfig {
        max_entries_per_collection: 100,
        default_policy: DlqExpiryPolicy {
            ttl_secs: 0,
            expiry_action: DlqExpiryAction::Drop,
        },
    };
    let mut dlq = SyncDlq::new(config);

    let id = dlq.enqueue(default_params());
    dlq.resolve_entry(id);

    let expired = dlq.sweep_expired();
    assert!(expired.is_empty());
    assert_eq!(dlq.total_entries(), 1);
}

#[test]
fn drain_and_restore() {
    let mut dlq = SyncDlq::new(DlqConfig::default());

    dlq.enqueue(DlqEnqueueParams {
        delta: vec![10, 20],
        violation_type: ViolationType::RateLimited,
        ..default_params()
    });
    dlq.enqueue(DlqEnqueueParams {
        collection: "users".into(),
        document_id: "u1".into(),
        mutation_id: 2,
        delta: vec![30, 40],
        ..default_params()
    });

    let drained = dlq.drain_for_persistence();
    assert_eq!(drained.len(), 2);
    assert_eq!(dlq.total_entries(), 0);

    let mut dlq2 = SyncDlq::new(DlqConfig::default());
    for entry in drained {
        dlq2.restore_entry(entry);
    }
    assert_eq!(dlq2.total_entries(), 2);
    assert_eq!(dlq2.entries_for_collection(1, "orders").len(), 1);
    assert_eq!(dlq2.entries_for_collection(1, "users").len(), 1);
}

#[test]
fn violation_type_display() {
    assert_eq!(
        ViolationType::PermissionDenied.to_string(),
        "permission_denied"
    );
    assert_eq!(ViolationType::RateLimited.to_string(), "rate_limited");
    assert_eq!(
        ViolationType::UniqueViolation {
            field: "email".into(),
            value: "x@y.com".into()
        }
        .to_string(),
        "unique:email=x@y.com"
    );
}

#[test]
fn increment_retry_count() {
    let mut dlq = SyncDlq::new(DlqConfig::default());
    let id = dlq.enqueue(DlqEnqueueParams {
        violation_type: ViolationType::ConstraintViolation {
            detail: "test".into(),
        },
        ..default_params()
    });

    assert!(dlq.increment_retry(id));
    assert!(dlq.increment_retry(id));
    let entry = dlq.get_entry(id).unwrap();
    assert_eq!(entry.retry_count, 2);
}

#[test]
fn per_collection_policy_overrides_default() {
    let mut dlq = SyncDlq::new(DlqConfig {
        default_policy: DlqExpiryPolicy {
            ttl_secs: 3600,
            expiry_action: DlqExpiryAction::Drop,
        },
        ..Default::default()
    });

    // Override for "important" collection.
    dlq.set_expiry_policy(
        1,
        "important",
        DlqExpiryPolicy {
            ttl_secs: 86400,
            expiry_action: DlqExpiryAction::Escalate,
        },
    );

    let default = dlq.expiry_policy(1, "regular");
    assert_eq!(default.ttl_secs, 3600);
    assert_eq!(default.expiry_action, DlqExpiryAction::Drop);

    let custom = dlq.expiry_policy(1, "important");
    assert_eq!(custom.ttl_secs, 86400);
    assert_eq!(custom.expiry_action, DlqExpiryAction::Escalate);
}
