use super::*;

const DB: DatabaseId = DatabaseId::new(1800);

fn chunk(database: &str, total_bytes: u64, data: Vec<u8>) -> CrossClusterSnapshotEnvelope {
    CrossClusterSnapshotEnvelope {
        source_cluster_id: "source".to_string(),
        source_database_id: database.to_string(),
        snapshot_lsn: 1,
        total_bytes,
        total_crc32c: 0,
        offset: 0,
        data,
        done: false,
    }
}

/// A bootstrap never installs as cut 0: a stamp of cut 0 skips on every
/// replica, because no `MirrorCut` raised it.
#[test]
fn the_bootstrap_cut_is_not_zero_and_sits_below_every_source_cut() {
    assert_ne!(BOOTSTRAP_CUT, 0);
    const { assert!(BOOTSTRAP_CUT < 1u64 << 32) };
}

#[test]
fn a_halted_metadata_apply_stops_the_bootstrap_at_once() {
    let wedge = WedgeReport {
        raft_index: 20,
        last_applied_watermark: 19,
        entry_kind: "MirrorCut".to_string(),
        error: "descriptor version anomaly".to_string(),
    };
    let cause = unlanded_cause(Some(&wedge), 1, "deadline").expect("no attempt clears it");
    assert!(cause.contains("index 20"), "{cause}");
    assert!(cause.contains("descriptor version anomaly"), "{cause}");
}

#[test]
fn a_failed_attempt_retries_up_to_the_bound() {
    assert_eq!(unlanded_cause(None, 1, "deadline"), None);
    assert_eq!(
        unlanded_cause(None, MAX_LAND_ATTEMPTS - 1, "deadline"),
        None
    );
    let cause = unlanded_cause(None, MAX_LAND_ATTEMPTS, "deadline").expect("the bound");
    assert!(cause.contains("deadline"), "{cause}");
}

#[test]
fn a_mirror_with_no_cut_starts_fresh() {
    assert_eq!(phase_of(&MirrorCutState::default()), BootstrapPhase::Fresh);
}

/// A partial re-issue plus a newer capture leaves rows the source deleted.
#[test]
fn an_installed_cut_with_no_applied_report_is_interrupted() {
    let state = MirrorCutState {
        ready_cut: BOOTSTRAP_CUT,
        ..MirrorCutState::default()
    };
    assert_eq!(phase_of(&state), BootstrapPhase::Interrupted);
}

#[test]
fn an_applied_report_leaves_only_the_status_move() {
    let state = MirrorCutState {
        ready_cut: BOOTSTRAP_CUT,
        applied_cut: BOOTSTRAP_CUT,
        ..MirrorCutState::default()
    };
    assert_eq!(phase_of(&state), BootstrapPhase::Installed);
}

#[test]
fn a_chunk_within_its_bounds_passes() {
    assert!(check_chunk(&chunk("1800", 3, vec![1, 2, 3]), DB).is_ok());
}

#[test]
fn a_chunk_of_another_database_is_refused() {
    assert!(matches!(
        check_chunk(&chunk("1801", 3, vec![1, 2, 3]), DB),
        Err(MirrorFailure::BootstrapFailed { .. })
    ));
}

#[test]
fn a_capture_past_the_bound_is_refused() {
    assert!(matches!(
        check_chunk(&chunk("1800", MAX_BOOTSTRAP_BYTES + 1, Vec::new()), DB),
        Err(MirrorFailure::BootstrapFailed { .. })
    ));
}

#[test]
fn a_chunk_past_the_bound_is_refused() {
    assert!(matches!(
        check_chunk(&chunk("1800", 3, vec![0; MAX_BOOTSTRAP_CHUNK + 1]), DB),
        Err(MirrorFailure::BootstrapFailed { .. })
    ));
}
