use std::path::PathBuf;

use nodedb_types::{MirrorCutState, MirrorFailure};
use tempfile::TempDir;

use super::super::test_fixture::mirror_descriptor;
use super::*;
use crate::control::security::catalog::SystemCatalog;
use crate::control::security::catalog::database_types::DatabaseDescriptor;

fn open_tmp_catalog(tmp: &TempDir) -> SystemCatalog {
    let path: PathBuf = tmp.path().join("system.redb");
    SystemCatalog::open(&path).expect("open catalog")
}

fn make_mirror_db(id: u64, name: &str, status: MirrorStatus) -> DatabaseDescriptor {
    mirror_descriptor(id, name, status)
}

#[test]
fn promoted_mirror_is_skipped() {
    let tmp = TempDir::new().unwrap();
    let catalog = open_tmp_catalog(&tmp);
    let db_id = DatabaseId::new(100);
    let db = make_mirror_db(db_id.as_u64(), "promoted_db", MirrorStatus::Promoted);
    catalog.put_database(&db).unwrap();

    let decisions = enumerate_resumable_mirrors(&catalog).unwrap();
    assert!(
        !decisions.iter().any(|d| d.database_name == "promoted_db"),
        "promoted mirror must be excluded from restart"
    );
}

#[test]
fn following_mirror_resumes_from_its_cut_state() {
    let tmp = TempDir::new().unwrap();
    let catalog = open_tmp_catalog(&tmp);
    let db_id = DatabaseId::new(101);
    let db = make_mirror_db(db_id.as_u64(), "follower_db", MirrorStatus::Following);
    catalog.put_database(&db).unwrap();

    let position = nodedb_types::MirrorGroupPosition {
        group_id: 2,
        log_index: 77,
    };
    catalog
        .raise_mirror_cut_state(
            db_id,
            &MirrorCutState {
                ready_cut: 99,
                positions: vec![position],
                ..MirrorCutState::default()
            },
        )
        .unwrap();

    let decisions = enumerate_resumable_mirrors(&catalog).unwrap();
    let d = decisions
        .iter()
        .find(|d| d.database_name == "follower_db")
        .unwrap();
    assert_eq!(d.database, db_id);
    assert_eq!(d.ready_cut, 99);
    assert_eq!(d.positions, vec![position]);
    assert!(!d.needs_bootstrap);
    assert!(d.wants_applier());
}

#[test]
fn mirror_with_no_cut_state_needs_bootstrap() {
    let tmp = TempDir::new().unwrap();
    let catalog = open_tmp_catalog(&tmp);
    let db_id = DatabaseId::new(103);
    let db = make_mirror_db(
        db_id.as_u64(),
        "fresh_db",
        MirrorStatus::Bootstrapping {
            bytes_done: 0,
            bytes_total: 0,
        },
    );
    catalog.put_database(&db).unwrap();

    let decisions = enumerate_resumable_mirrors(&catalog).unwrap();
    let d = decisions
        .iter()
        .find(|d| d.database_name == "fresh_db")
        .unwrap();
    assert_eq!(d.ready_cut, 0);
    assert!(d.positions.is_empty());
    assert!(d.needs_bootstrap);
    assert!(d.wants_applier());
}

#[test]
fn a_failed_mirror_stays_listed_and_gets_no_applier() {
    let tmp = TempDir::new().unwrap();
    let catalog = open_tmp_catalog(&tmp);
    let db = make_mirror_db(
        104,
        "failed_db",
        MirrorStatus::Failed {
            failure: MirrorFailure::SourceDropped,
        },
    );
    catalog.put_database(&db).unwrap();

    let decisions = enumerate_resumable_mirrors(&catalog).unwrap();
    let d = decisions
        .iter()
        .find(|d| d.database_name == "failed_db")
        .unwrap();
    assert!(!d.wants_applier());
}
