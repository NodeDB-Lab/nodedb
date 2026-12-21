use nodedb_types::{MirrorCutState, MirrorStatus};

use super::*;
use crate::control::mirror::test_fixture::mirror_descriptor;

const DB: u64 = 1200;

fn shared(dir: &tempfile::TempDir) -> std::sync::Arc<SharedState> {
    let wal = std::sync::Arc::new(
        crate::wal::WalManager::open_for_testing(&dir.path().join("test.wal")).expect("wal"),
    );
    let (dispatcher, _data_sides) = crate::bridge::dispatch::Dispatcher::new(1, 64);
    SharedState::new(dispatcher, wal).expect("state")
}

fn hold(state: &SharedState, status: MirrorStatus, cap_ordinal: i64) {
    let descriptor = mirror_descriptor(DB, "mirror_db", status);
    let catalog = state.credentials.catalog();
    catalog.put_database(&descriptor).expect("descriptor");
    catalog
        .raise_mirror_cut_state(
            DatabaseId::new(DB),
            &MirrorCutState {
                ready_cut: 2,
                applied_cut: 2,
                cap_ordinal,
                ..MirrorCutState::default()
            },
        )
        .expect("cut state");
    state.mirror.fence.apply_descriptor(&descriptor);
}

#[test]
fn a_read_on_a_mirror_caps_at_its_applied_cut() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = shared(&dir);
    hold(&state, MirrorStatus::Following, 42);
    let cap = mirror_cap(&state, DatabaseId::new(DB))
        .expect("read")
        .expect("a mirror has a cap");
    assert_eq!(cap, StatementCap { cap: 42, marker: 0 });
    assert_eq!(
        history_clock_ns(&state, DatabaseId::new(DB)).expect("read"),
        42
    );
}

#[test]
fn a_promoted_mirror_and_a_plain_database_have_no_cap() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = shared(&dir);
    hold(&state, MirrorStatus::Promoted, 42);
    assert_eq!(
        mirror_cap(&state, DatabaseId::new(DB)).expect("read"),
        None,
        "a promoted mirror reads under the local clock"
    );
    assert_eq!(
        mirror_cap(&state, DatabaseId::new(DB + 1)).expect("read"),
        None
    );
}
