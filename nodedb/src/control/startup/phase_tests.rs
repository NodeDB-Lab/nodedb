use super::*;

#[test]
fn phase_order_matches_u8() {
    // Sequential ordering matches the repr(u8) values. If
    // a new phase is inserted mid-sequence, PHASE_COUNT
    // must be bumped to keep this test honest.
    let ordered = [
        StartupPhase::Boot,
        StartupPhase::WalRecovery,
        StartupPhase::ClusterCatalogOpen,
        StartupPhase::DataPlaneReplay,
        StartupPhase::RaftMetadataReplay,
        StartupPhase::SchemaCacheWarmup,
        StartupPhase::CatalogSanityCheck,
        StartupPhase::DataGroupsReplay,
        StartupPhase::TransportBind,
        StartupPhase::WarmPeers,
        StartupPhase::HealthLoopStart,
        StartupPhase::GatewayEnable,
        StartupPhase::Serving,
        StartupPhase::Failed,
    ];
    assert_eq!(ordered.len(), PHASE_COUNT);
    for (i, phase) in ordered.iter().enumerate() {
        assert_eq!(phase.as_u8() as usize, i);
        assert_eq!(StartupPhase::from_u8(i as u8), Some(*phase));
    }
    // Monotonic comparisons on the non-terminal sequence.
    for pair in ordered[..PHASE_COUNT - 1].windows(2) {
        assert!(pair[0] < pair[1]);
    }
}

#[test]
fn next_chain_terminates_at_serving() {
    let mut cur = StartupPhase::Boot;
    let mut count = 1;
    while let Some(n) = cur.next() {
        cur = n;
        count += 1;
        if count > PHASE_COUNT {
            panic!("phase chain failed to terminate");
        }
    }
    assert_eq!(cur, StartupPhase::Serving);
}

#[test]
fn failed_has_no_next() {
    assert_eq!(StartupPhase::Failed.next(), None);
}

#[test]
fn from_u8_rejects_unknown() {
    assert_eq!(StartupPhase::from_u8(99), None);
}

#[test]
fn names_are_unique() {
    let mut seen = std::collections::HashSet::new();
    for i in 0..PHASE_COUNT as u8 {
        let p = StartupPhase::from_u8(i).unwrap();
        assert!(seen.insert(p.name()), "duplicate name for {p:?}");
    }
}

#[test]
fn display_matches_name() {
    assert_eq!(StartupPhase::GatewayEnable.to_string(), "gateway_enable");
}
