use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use nodedb_types::{DatabaseId, MirrorCutState, MirrorMode, MirrorOrigin, MirrorStatus};
use tempfile::TempDir;

use super::*;
use crate::control::security::catalog::SystemCatalog;

fn open_tmp_catalog(tmp: &TempDir) -> SystemCatalog {
    let path: PathBuf = tmp.path().join("system.redb");
    SystemCatalog::open(&path).expect("open catalog")
}

fn sample_origin(status: MirrorStatus) -> MirrorOrigin {
    MirrorOrigin {
        source_cluster: "prod-us".to_string(),
        source_database: DatabaseId::new(0),
        source_database_name: "source_db".to_string(),
        mode: MirrorMode::Async,
        status,
    }
}

fn applied_at(cut_ms: u64) -> MirrorCutState {
    MirrorCutState {
        ready_cut: 1,
        applied_cut: 1,
        applied_cut_hlc_ns: cut_ms.saturating_mul(1_000_000),
        ..MirrorCutState::default()
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_millis() as u64
}

#[test]
fn strong_on_mirror_returns_reject() {
    let tmp = TempDir::new().unwrap();
    let catalog = open_tmp_catalog(&tmp);
    let db_id = DatabaseId::new(1024);
    let origin = sample_origin(MirrorStatus::Following);

    match check_mirror_read_consistency(&catalog, db_id, &origin, ReadConsistency::Strong, now_ms())
    {
        MirrorReadOutcome::Reject {
            sqlstate_code,
            message,
        } => {
            assert_eq!(sqlstate_code, sqlstate::STALE_READ_NOT_LEADER);
            assert!(
                message.contains("prod-us"),
                "error message should mention source cluster: {message}"
            );
        }
        MirrorReadOutcome::ServeLocally => panic!("Strong should be rejected on a mirror"),
    }
}

/// A first capture lands in pieces, so no level reads it.
#[test]
fn a_bootstrapping_mirror_serves_no_level() {
    let tmp = TempDir::new().unwrap();
    let catalog = open_tmp_catalog(&tmp);
    let origin = sample_origin(MirrorStatus::Bootstrapping {
        bytes_done: 0,
        bytes_total: 0,
    });
    for level in [
        ReadConsistency::Strong,
        ReadConsistency::Eventual,
        ReadConsistency::BoundedStaleness(Duration::from_secs(600)),
    ] {
        assert!(
            matches!(
                check_mirror_read_consistency(
                    &catalog,
                    DatabaseId::new(1030),
                    &origin,
                    level,
                    now_ms()
                ),
                MirrorReadOutcome::Reject { .. }
            ),
            "{level:?}"
        );
    }
}

#[test]
fn eventual_on_mirror_serves_locally() {
    let tmp = TempDir::new().unwrap();
    let catalog = open_tmp_catalog(&tmp);
    let db_id = DatabaseId::new(1025);
    let origin = sample_origin(MirrorStatus::Following);

    match check_mirror_read_consistency(
        &catalog,
        db_id,
        &origin,
        ReadConsistency::Eventual,
        now_ms(),
    ) {
        MirrorReadOutcome::ServeLocally => {}
        MirrorReadOutcome::Reject { message, .. } => {
            panic!("Eventual should serve locally, got reject: {message}")
        }
    }
}

#[test]
fn bounded_staleness_fresh_mirror_serves_locally() {
    let tmp = TempDir::new().unwrap();
    let catalog = open_tmp_catalog(&tmp);
    let db_id = DatabaseId::new(1026);
    let origin = sample_origin(MirrorStatus::Following);

    catalog
        .raise_mirror_cut_state(db_id, &applied_at(now_ms()))
        .unwrap();

    let bound = ReadConsistency::BoundedStaleness(Duration::from_secs(10));
    match check_mirror_read_consistency(&catalog, db_id, &origin, bound, now_ms()) {
        MirrorReadOutcome::ServeLocally => {}
        MirrorReadOutcome::Reject { message, .. } => {
            panic!("Fresh mirror should serve locally, got reject: {message}")
        }
    }
}

#[test]
fn bounded_staleness_stale_mirror_returns_reject() {
    let tmp = TempDir::new().unwrap();
    let catalog = open_tmp_catalog(&tmp);
    let db_id = DatabaseId::new(1027);
    let origin = sample_origin(MirrorStatus::Degraded);

    // The applied cut is 60 seconds old.
    let stale_ms = now_ms().saturating_sub(60_000);
    catalog
        .raise_mirror_cut_state(db_id, &applied_at(stale_ms))
        .unwrap();

    // Bound = 5 seconds; actual lag ≈ 60 seconds.
    let bound = ReadConsistency::BoundedStaleness(Duration::from_secs(5));
    match check_mirror_read_consistency(&catalog, db_id, &origin, bound, now_ms()) {
        MirrorReadOutcome::Reject {
            sqlstate_code,
            message,
        } => {
            assert_eq!(sqlstate_code, sqlstate::STALE_READ_NOT_LEADER);
            assert!(
                message.contains("5000") || message.contains("ms"),
                "error message should contain lag info: {message}"
            );
        }
        MirrorReadOutcome::ServeLocally => panic!("Stale mirror should be rejected"),
    }
}

/// A ready cut that no group applied yet gives no staleness bound.
#[test]
fn bounded_staleness_with_no_applied_cut_returns_reject() {
    let tmp = TempDir::new().unwrap();
    let catalog = open_tmp_catalog(&tmp);
    let db_id = DatabaseId::new(1029);
    let origin = sample_origin(MirrorStatus::Following);
    catalog
        .raise_mirror_cut_state(
            db_id,
            &MirrorCutState {
                ready_cut: 1,
                ..MirrorCutState::default()
            },
        )
        .unwrap();
    let bound = ReadConsistency::BoundedStaleness(Duration::from_secs(5));
    assert!(matches!(
        check_mirror_read_consistency(&catalog, db_id, &origin, bound, now_ms()),
        MirrorReadOutcome::Reject { .. }
    ));
}

/// A stopped link keeps its readable copy, under the same consistency
/// rules as a following mirror.
#[test]
fn a_failed_mirror_still_serves_reads() {
    let tmp = TempDir::new().unwrap();
    let catalog = open_tmp_catalog(&tmp);
    let db_id = DatabaseId::new(1030);
    let origin = sample_origin(MirrorStatus::Failed {
        failure: nodedb_types::MirrorFailure::LogTruncated {
            group: 1,
            first_available: 9,
        },
    });
    catalog
        .raise_mirror_cut_state(db_id, &applied_at(now_ms()))
        .unwrap();
    for consistency in [
        ReadConsistency::Eventual,
        ReadConsistency::BoundedStaleness(Duration::from_secs(60)),
    ] {
        assert!(matches!(
            check_mirror_read_consistency(&catalog, db_id, &origin, consistency, now_ms()),
            MirrorReadOutcome::ServeLocally
        ));
    }
}

#[test]
fn promoted_mirror_always_serves_locally() {
    let tmp = TempDir::new().unwrap();
    let catalog = open_tmp_catalog(&tmp);
    let db_id = DatabaseId::new(1028);
    let origin = sample_origin(MirrorStatus::Promoted);

    for consistency in [
        ReadConsistency::Strong,
        ReadConsistency::Eventual,
        ReadConsistency::BoundedStaleness(Duration::from_secs(1)),
    ] {
        match check_mirror_read_consistency(&catalog, db_id, &origin, consistency, now_ms()) {
            MirrorReadOutcome::ServeLocally => {}
            MirrorReadOutcome::Reject { message, .. } => {
                panic!("Promoted mirror should always serve locally, got: {message}")
            }
        }
    }
}
