use std::path::PathBuf;

use nodedb_types::{DatabaseId, MirrorCutState, MirrorGroupPosition};
use tempfile::TempDir;

use super::*;

fn open_tmp_catalog(tmp: &TempDir) -> SystemCatalog {
    let path: PathBuf = tmp.path().join("system.redb");
    SystemCatalog::open(&path).expect("open catalog")
}

fn state(ready_cut: u64, applied_cut: u64) -> MirrorCutState {
    MirrorCutState {
        ready_cut,
        applied_cut,
        applied_cut_hlc_ns: 1_700_000_000_000_000_000,
        cap_ordinal: 9,
        positions: vec![MirrorGroupPosition {
            group_id: 1,
            log_index: 42,
        }],
        epochs: Vec::new(),
        fence_epoch: 0,
        source_timeline: None,
    }
}

/// A rebuild forgets every position and cut, and keeps the fence.
#[test]
fn a_reset_keeps_only_the_fence() {
    let tmp = TempDir::new().unwrap();
    let catalog = open_tmp_catalog(&tmp);
    let db = DatabaseId::new(1300);
    let held = MirrorCutState {
        fence_epoch: 7,
        ..state(5, 4)
    };
    catalog.raise_mirror_cut_state(db, &held).unwrap();
    catalog.reset_mirror_cut_state(db).unwrap();
    assert_eq!(
        catalog.get_mirror_cut_state(db).unwrap(),
        Some(MirrorCutState {
            fence_epoch: 7,
            ..MirrorCutState::default()
        })
    );
}

fn pin(link_id: u64, database: u64, log_index: u64) -> MirrorPin {
    MirrorPin {
        link_id,
        client: "dr".to_string(),
        database,
        positions: vec![MirrorGroupPosition {
            group_id: 1,
            log_index,
        }],
        acked_ms: 5,
        state: MirrorPinState::Live,
        mode: nodedb_types::MirrorMode::Async,
        acked_ordinal: 0,
    }
}

#[test]
fn a_pin_merges_on_raise_and_a_delete_removes_it() {
    let tmp = TempDir::new().expect("tempdir");
    let catalog = open_tmp_catalog(&tmp);
    catalog.raise_mirror_pin(&pin(1, 1024, 40)).expect("raise");
    catalog.raise_mirror_pin(&pin(1, 1024, 30)).expect("raise");
    assert_eq!(
        catalog.list_mirror_pins().expect("list"),
        vec![pin(1, 1024, 40)]
    );
    catalog.delete_mirror_pin(1).expect("delete");
    assert!(catalog.list_mirror_pins().expect("list").is_empty());
}

#[test]
fn a_database_drop_stops_only_its_own_pins() {
    let tmp = TempDir::new().expect("tempdir");
    let catalog = open_tmp_catalog(&tmp);
    catalog.raise_mirror_pin(&pin(1, 1024, 40)).expect("raise");
    catalog.raise_mirror_pin(&pin(2, 1025, 40)).expect("raise");
    catalog.mark_mirror_pins_source_dropped(1024).expect("mark");
    let pins = catalog.list_mirror_pins().expect("list");
    assert_eq!(pins[0].state, MirrorPinState::SourceDropped);
    assert_eq!(pins[1].state, MirrorPinState::Live);
}

#[test]
fn a_cut_state_round_trips() {
    let tmp = TempDir::new().expect("tempdir");
    let catalog = open_tmp_catalog(&tmp);
    let db_id = DatabaseId::new(1024);
    assert!(
        catalog
            .raise_mirror_cut_state(db_id, &state(2, 1))
            .expect("raise")
    );
    assert_eq!(
        catalog.get_mirror_cut_state(db_id).expect("read"),
        Some(state(2, 1))
    );
}

#[test]
fn an_unknown_database_has_no_cut_state() {
    let tmp = TempDir::new().expect("tempdir");
    let catalog = open_tmp_catalog(&tmp);
    assert!(
        catalog
            .get_mirror_cut_state(DatabaseId::new(9999))
            .expect("read")
            .is_none()
    );
}

#[test]
fn a_late_state_moves_nothing_back() {
    let tmp = TempDir::new().expect("tempdir");
    let catalog = open_tmp_catalog(&tmp);
    let db_id = DatabaseId::new(1025);
    catalog
        .raise_mirror_cut_state(db_id, &state(5, 4))
        .expect("raise");
    assert!(
        !catalog
            .raise_mirror_cut_state(db_id, &state(4, 4))
            .expect("raise")
    );
    assert_eq!(
        catalog.get_mirror_cut_state(db_id).expect("read"),
        Some(state(5, 4))
    );
}

#[test]
fn a_delete_removes_the_row_and_replays_cleanly() {
    let tmp = TempDir::new().expect("tempdir");
    let catalog = open_tmp_catalog(&tmp);
    let db_id = DatabaseId::new(1026);
    catalog
        .raise_mirror_cut_state(db_id, &state(1, 1))
        .expect("raise");
    for _ in 0..2 {
        catalog.delete_mirror_cut_state(db_id).expect("delete");
        assert!(catalog.get_mirror_cut_state(db_id).expect("read").is_none());
    }
}
