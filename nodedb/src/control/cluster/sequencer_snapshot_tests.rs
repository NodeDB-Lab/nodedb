use std::collections::HashMap;

use nodedb_cluster::calvin::CalvinCompletionRegistry;

use super::*;

fn state_machine() -> Arc<Mutex<SequencerStateMachine>> {
    Arc::new(Mutex::new(SequencerStateMachine::new(
        HashMap::new(),
        CalvinCompletionRegistry::new_detached(),
    )))
}

/// An installed payload is kept durably and restores the state machine:
/// its applied index becomes the state machine's. The kept bases it
/// skips are whole no more.
#[test]
fn an_installed_snapshot_is_kept_and_restored() {
    let dir = tempfile::tempdir().expect("tempdir");
    let leader = SequencerSnapshotStore::new(state_machine(), dir.path());
    let bytes = leader.capture(9).expect("capture");

    let catalog =
        crate::control::security::catalog::SystemCatalog::open(&dir.path().join("system.redb"))
            .expect("catalog");
    let bases = crate::control::state::CalvinBases::default();
    bases
        .record_kept(&catalog, &[(4, 3), (5, 10)])
        .expect("kept");

    let follower_sm = state_machine();
    let follower = SequencerSnapshotStore::new(Arc::clone(&follower_sm), dir.path());
    follower.install(&bytes, &bases, &catalog).expect("install");
    assert_eq!(bases.base(4), None, "inputs 3..=9 were skipped");
    assert!(bases.base(5).is_some());
    assert_eq!(catalog.load_calvin_sequencer_install().expect("load"), 9);
    assert_eq!(
        follower_sm
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .current_committed_index(),
        Some(9)
    );
    let kept = std::fs::read(dir.path().join("calvin").join(SNAPSHOT_FILE)).expect("kept");
    assert_eq!(kept, bytes);
}
