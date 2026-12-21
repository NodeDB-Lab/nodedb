use super::*;
use nodedb_cluster::DescriptorKind;
use nodedb_types::Hlc;
use std::collections::HashMap;

fn make_config(full_secs: u64, threshold_pct: u8) -> LeaseRenewalConfig {
    LeaseRenewalConfig {
        check_interval: Duration::from_secs(1),
        full_duration: Duration::from_secs(full_secs),
        threshold_pct,
    }
}

fn make_lease(node_id: u64, expires_wall_ns: u64) -> DescriptorLease {
    DescriptorLease {
        descriptor_id: DescriptorId::new(0, 1, DescriptorKind::Collection, "x".to_string()),
        version: 1,
        node_id,
        expires_at: Hlc::new(expires_wall_ns, 0),
    }
}

#[test]
fn threshold_remaining_ns_basic() {
    let config = make_config(100, 20);
    assert_eq!(config.threshold_remaining_ns(), 20 * 1_000_000_000);
}

#[test]
fn threshold_remaining_ns_zero_pct() {
    let config = make_config(100, 0);
    assert_eq!(config.threshold_remaining_ns(), 0);
}

#[test]
fn threshold_clamped_at_100() {
    let tuning = ClusterTransportTuning {
        descriptor_lease_renewal_threshold_pct: 250,
        ..ClusterTransportTuning::default()
    };
    let config = LeaseRenewalConfig::from_tuning(&tuning);
    assert_eq!(config.threshold_pct, 100);
}

/// Test the pure filtering logic of `collect_near_expiry` by
/// walking a `HashMap<(DescriptorId, u64), DescriptorLease>`
/// directly. We can't easily construct a full `SharedState`
/// in a unit test, so this helper mirrors the real one but
/// takes the cache inputs directly.
fn collect_near_expiry_pure(
    leases: &HashMap<(DescriptorId, u64), DescriptorLease>,
    self_node_id: u64,
    now_wall_ns: u64,
    config: &LeaseRenewalConfig,
) -> Vec<(DescriptorId, u64)> {
    let threshold_ns = config.threshold_remaining_ns();
    leases
        .iter()
        .filter_map(|((id, node_id), lease)| {
            if *node_id != self_node_id {
                return None;
            }
            let remaining_ns = lease.expires_at.wall_ns.saturating_sub(now_wall_ns);
            if remaining_ns < threshold_ns {
                Some((id.clone(), lease.version))
            } else {
                None
            }
        })
        .collect()
}

#[test]
fn picks_only_near_expiry_self_leases() {
    let now_ns = 1_000_000_000_000u64;
    // 100s lease, 20% threshold = renew when < 20s remaining.
    let config = make_config(100, 20);

    // Lease 1: this node, 50s remaining → NOT near expiry.
    // Lease 2: this node, 10s remaining → near expiry, picked.
    // Lease 3: OTHER node, 10s remaining → skipped (wrong node).
    // Lease 4: this node, already expired → near expiry, picked.
    let mut leases = HashMap::new();
    let id_a = DescriptorId::new(0, 1, DescriptorKind::Collection, "a".to_string());
    let id_b = DescriptorId::new(0, 1, DescriptorKind::Collection, "b".to_string());
    let id_c = DescriptorId::new(0, 1, DescriptorKind::Collection, "c".to_string());
    let id_d = DescriptorId::new(0, 1, DescriptorKind::Collection, "d".to_string());
    leases.insert(
        (id_a.clone(), 1),
        make_lease(1, now_ns + 50 * 1_000_000_000),
    );
    leases.insert(
        (id_b.clone(), 1),
        make_lease(1, now_ns + 10 * 1_000_000_000),
    );
    leases.insert(
        (id_c.clone(), 2),
        make_lease(2, now_ns + 10 * 1_000_000_000),
    );
    leases.insert((id_d.clone(), 1), make_lease(1, now_ns - 1_000_000_000));

    let picked = collect_near_expiry_pure(&leases, 1, now_ns, &config);
    let names: Vec<String> = picked.iter().map(|(id, _)| id.name.clone()).collect();
    assert_eq!(picked.len(), 2);
    assert!(names.contains(&"b".to_string()));
    assert!(names.contains(&"d".to_string()));
    assert!(!names.contains(&"a".to_string()));
    assert!(!names.contains(&"c".to_string()));
}

/// A catalog read error skips the lease: no renew, no release.
#[test]
fn catalog_read_error_skips_the_lease() {
    let lookup: crate::Result<Option<u64>> = Err(crate::Error::Storage {
        engine: "catalog".into(),
        detail: "read failed".into(),
    });
    assert_eq!(renewal_step(3, &lookup), RenewalStep::Skip);
}

/// A dropped descriptor releases the lease. A live one renews at the
/// higher of the held and catalog versions.
#[test]
fn lookup_outcome_picks_the_step() {
    assert_eq!(renewal_step(3, &Ok(None)), RenewalStep::ReleaseDropped);
    assert_eq!(renewal_step(3, &Ok(Some(5))), RenewalStep::Renew(5));
    assert_eq!(renewal_step(7, &Ok(Some(5))), RenewalStep::Renew(7));
}

#[test]
fn empty_cache_returns_empty_vec() {
    let leases = HashMap::new();
    let config = make_config(100, 20);
    let picked = collect_near_expiry_pure(&leases, 1, 0, &config);
    assert!(picked.is_empty());
}
