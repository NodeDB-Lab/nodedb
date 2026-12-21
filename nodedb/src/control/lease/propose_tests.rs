use super::*;

#[test]
fn compute_expires_at_advances_wall_clock() {
    let now = Hlc::new(1_000_000_000, 5);
    let expires = compute_expires_at(now, Duration::from_secs(300));
    assert_eq!(expires.wall_ns, 1_000_000_000 + 300 * 1_000_000_000);
    assert_eq!(expires.logical, 0);
    assert!(expires > now);
}

#[test]
fn compute_expires_at_zero_duration_is_strictly_greater_than_zero_hlc() {
    let now = Hlc::new(0, 0);
    let expires = compute_expires_at(now, Duration::from_secs(0));
    assert_eq!(expires, Hlc::new(0, 0));
}

#[test]
fn drain_rejection_is_typed_retryable_and_keeps_descriptor_identity() {
    use nodedb_cluster::DescriptorKind;

    let descriptor = DescriptorId::new(0, 1, DescriptorKind::Collection, "orders".to_string());
    let owners = [nodedb_cluster::DrainOwner::MoveTenant {
        tenant_id: 1,
        source_db_id: 1024,
    }];
    match drain_in_progress_error(&descriptor, 7, &owners) {
        Error::RetryableSchemaChanged { descriptor: detail } => {
            assert!(
                detail.contains("orders"),
                "descriptor identity lost: {detail}"
            );
            assert!(detail.contains("version 7"), "version lost: {detail}");
            assert!(detail.contains("being moved"), "drain owner lost: {detail}");
        }
        other => panic!("expected RetryableSchemaChanged, got {other:?}"),
    }
}

#[test]
fn compute_expires_at_saturates_on_overflow() {
    let now = Hlc::new(u64::MAX - 100, 0);
    let expires = compute_expires_at(now, Duration::from_secs(u64::MAX));
    assert_eq!(expires.wall_ns, u64::MAX);
}
