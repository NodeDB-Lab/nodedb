use super::*;
use crate::wal::WalManager;

fn wal(dir: &tempfile::TempDir) -> WalManager {
    WalManager::open_for_testing(&dir.path().join("wal")).expect("wal")
}

fn recovered(lsn: u64) -> RecoveredChanges {
    RecoveredChanges {
        lsn: Lsn::new(lsn),
        tenant_id: TenantId::new(1),
        database_id: DatabaseId::DEFAULT,
        vshard_id: VShardId::new(0),
        commit_hlc: 7,
        rows: Vec::new(),
        stream: None,
    }
}

/// An entry holds its records until its group's saved floor covers it.
/// A floor releases no other group's entries.
#[test]
fn a_saved_floor_releases_the_entries_it_covers() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = wal(&dir);
    let entries = UnjournaledEntries::new();
    entries.note_marker(4, 9, wal.floor_holds().hold(Lsn::new(30)));
    entries.note_marker(4, 12, wal.floor_holds().hold(Lsn::new(40)));
    entries.note_marker(5, 3, wal.floor_holds().hold(Lsn::new(45)));
    assert_eq!(wal.floor_holds().lowest(), Some(Lsn::new(30)));
    entries.release_through(4, 10);
    assert_eq!(entries.len(), 2);
    assert_eq!(wal.floor_holds().lowest(), Some(Lsn::new(40)));
    entries.release_unhosted(|group_id| group_id != 5);
    assert_eq!(entries.len(), 1);
    entries.release_through(4, 12);
    assert_eq!(wal.floor_holds().lowest(), None);
}

/// A delivery takes what boot read once. The entry keeps its holds
/// until a floor covers it.
#[test]
fn a_recovered_entry_restages_once_and_holds_until_its_floor() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = wal(&dir);
    let entries = UnjournaledEntries::new();
    entries.insert_recovered(
        4,
        9,
        recovered(50),
        vec![wal.floor_holds().hold(Lsn::new(30))],
    );
    entries.hold_from(4, 9, wal.floor_holds().hold(Lsn::new(20)));
    assert_eq!(entries.take_recovered(4, 9), Some(recovered(50)));
    assert_eq!(entries.take_recovered(4, 9), None);
    assert_eq!(wal.floor_holds().lowest(), Some(Lsn::new(20)));
    // A restaged entry is not one boot read and no delivery restaged.
    entries.release_recovered(|_| false);
    assert_eq!(entries.len(), 1);
    entries.release_through(4, 9);
    assert_eq!(wal.floor_holds().lowest(), None);
}

/// The end of boot's replay releases every entry no delivery restaged,
/// except in a group that waits for a snapshot install.
#[test]
fn the_end_of_replay_releases_the_entries_no_delivery_restaged() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = wal(&dir);
    let entries = UnjournaledEntries::new();
    entries.insert_recovered(
        4,
        9,
        recovered(50),
        vec![wal.floor_holds().hold(Lsn::new(30))],
    );
    entries.insert_recovered(
        6,
        2,
        recovered(60),
        vec![wal.floor_holds().hold(Lsn::new(35))],
    );
    entries.note_marker(4, 10, wal.floor_holds().hold(Lsn::new(70)));
    entries.release_recovered(|group_id| group_id == 6);
    assert_eq!(entries.take_recovered(4, 9), None);
    assert_eq!(entries.take_recovered(6, 2), Some(recovered(60)));
    assert_eq!(entries.len(), 2);
    assert_eq!(wal.floor_holds().lowest(), Some(Lsn::new(35)));
}

/// An entry applied again replaces what boot read for it.
#[test]
fn a_new_apply_replaces_what_boot_read() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = wal(&dir);
    let entries = UnjournaledEntries::new();
    entries.insert_recovered(
        4,
        9,
        recovered(50),
        vec![wal.floor_holds().hold(Lsn::new(30))],
    );
    entries.note_marker(4, 9, wal.floor_holds().hold(Lsn::new(80)));
    assert_eq!(entries.take_recovered(4, 9), None);
    assert_eq!(wal.floor_holds().lowest(), Some(Lsn::new(80)));
}
