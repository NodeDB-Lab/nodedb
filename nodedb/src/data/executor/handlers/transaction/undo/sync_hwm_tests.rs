use nodedb_types::sync::wire::SyncProvenance;

use crate::data::executor::core_loop::tests::make_core_with_dir;

const KEY: (u64, u64) = (9, 4);

fn prov(seq: u64) -> SyncProvenance {
    SyncProvenance {
        producer_id: KEY.0,
        epoch: 1,
        stream_id: KEY.1,
        seq,
    }
}

#[test]
fn a_rollback_lowers_the_mark_when_nothing_interleaved() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    core.sync_hwm.insert(KEY, 5);
    let undo = core.capture_sync_hwm_undo(Some(&prov(6))).expect("undo");
    core.sync_commit(&prov(6));

    core.rollback_undo_log(0, 1, vec![undo]).expect("rollback");
    assert_eq!(core.sync_hwm.get(&KEY).copied(), Some(5));
}

#[test]
fn a_rollback_keeps_a_mark_an_interleaved_write_raised() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    core.sync_hwm.insert(KEY, 5);
    let undo = core.capture_sync_hwm_undo(Some(&prov(6))).expect("undo");
    core.sync_commit(&prov(6));
    core.sync_commit(&prov(7));

    core.rollback_undo_log(0, 1, vec![undo]).expect("rollback");
    assert_eq!(
        core.sync_hwm.get(&KEY).copied(),
        Some(7),
        "the interleaved frame is not admitted again"
    );
}

#[test]
fn a_rollback_removes_a_mark_the_write_created() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let undo = core.capture_sync_hwm_undo(Some(&prov(1))).expect("undo");
    core.sync_commit(&prov(1));

    core.rollback_undo_log(0, 1, vec![undo]).expect("rollback");
    assert!(!core.sync_hwm.contains_key(&KEY));
}
