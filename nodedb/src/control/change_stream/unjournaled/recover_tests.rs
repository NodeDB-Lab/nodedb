use super::*;
use crate::event::cdc::position::ReplicatedPosition;
use crate::wal::RedoRowKind;
use crate::wal::WalManager;
use crate::wal::manager::NO_APPLY_KEY;

const TENANT: TenantId = TenantId::new(1);
const VSHARD: VShardId = VShardId::new(0);
const DB: DatabaseId = DatabaseId::DEFAULT;

fn row(id: &str) -> RedoRowChange {
    RedoRowChange {
        collection: "orders".into(),
        row: id.into(),
        kind: RedoRowKind::Insert,
    }
}

/// Append the marker of the entry at `log_index` of group 4 under
/// `key`, with `changes` as its tail. Returns its LSN.
fn marker(wal: &WalManager, key: u64, log_index: u64, changes: &MarkerChanges) -> Lsn {
    let head = ChangePositionMarker {
        apply_key: key,
        position: ReplicatedPosition {
            epoch: 0,
            group_id: 4,
            log_index,
        },
    };
    wal.appender(NO_APPLY_KEY)
        .with_commit_hlc(77)
        .append_change_position(
            TENANT,
            VSHARD,
            DB,
            &head.with_changes(changes).expect("encode"),
        )
        .expect("append marker")
}

fn forward(wal: &WalManager, key: u64) -> Lsn {
    wal.appender(key)
        .with_event_source(crate::event::EventSource::User)
        .append_put(TENANT, VSHARD, DB, b"row")
        .expect("append put")
}

/// An applied entry keeps its marker's rows and LSN. A marker whose
/// write never applied, one refused for good, and one withheld are not
/// kept.
#[test]
fn boot_keeps_each_applied_entry_that_publishes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("wal");
    let rows = MarkerChanges::Rows(vec![row("a"), row("b")]);

    let applied = marker(&wal, 0xA, 9, &rows);
    forward(&wal, 0xA);

    marker(&wal, 0xB, 10, &rows);

    marker(&wal, 0xC, 11, &rows);
    let refused = forward(&wal, 0xC);
    wal.appender(0xC)
        .append_write_aborted(TENANT, VSHARD, DB, refused)
        .expect("abort");

    marker(&wal, 0xD, 12, &rows);
    forward(&wal, 0xD);
    marker(&wal, 0xD, 12, &MarkerChanges::Withheld);
    wal.sync().expect("sync");

    let entries = UnjournaledEntries::new();
    let kept = entries
        .recover(&wal.replay().expect("replay"), wal.floor_holds())
        .expect("recover");
    assert_eq!(kept, 1);
    assert_eq!(
        entries.take_recovered(4, 9),
        Some(RecoveredChanges {
            lsn: applied,
            tenant_id: TENANT,
            database_id: DB,
            vshard_id: VSHARD,
            commit_hlc: 77,
            rows: vec![row("a"), row("b")],
            stream: None,
        })
    );
    for log_index in [10, 11, 12] {
        assert_eq!(entries.take_recovered(4, log_index), None);
    }
    assert_eq!(wal.floor_holds().lowest(), Some(applied));
}

/// A versioned point write cancels its own forward record with a keyed
/// marker and keeps the part that carries its row: it applied, and its
/// events stage again. A redo's marker reads its rows from the redo
/// record.
#[test]
fn boot_keeps_a_cancelled_forward_with_parts_and_reads_redo_rows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("wal");

    let point = marker(&wal, 0xE, 20, &MarkerChanges::Rows(vec![row("p")]));
    let origin = forward(&wal, 0xE);
    forward(&wal, 0xE);
    wal.appender(0xE)
        .append_write_aborted(TENANT, VSHARD, DB, origin)
        .expect("abort");

    let redo_marker = marker(&wal, 0xF, 21, &MarkerChanges::OfRedo);
    let redo = crate::wal::RedoRecord {
        version: 1,
        ops: Vec::new(),
        calvin_stamp: None,
        cross_shard_applied: None,
        row_sources: Vec::new(),
        publishes: Vec::new(),
        row_changes: vec![row("r1"), row("r2")],
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    }
    .to_bytes()
    .expect("encode redo");
    wal.appender(0xF)
        .with_event_source(crate::event::EventSource::User)
        .append_transaction_redo_bytes(TENANT, VSHARD, DB, &redo)
        .expect("append redo");
    wal.sync().expect("sync");

    let entries = UnjournaledEntries::new();
    let kept = entries
        .recover(&wal.replay().expect("replay"), wal.floor_holds())
        .expect("recover");
    assert_eq!(kept, 2);
    let point_changes = entries.take_recovered(4, 20).expect("the point write");
    assert_eq!(point_changes.lsn, point);
    assert_eq!(point_changes.rows, vec![row("p")]);
    let redo_changes = entries.take_recovered(4, 21).expect("the redo");
    assert_eq!(redo_changes.lsn, redo_marker);
    assert_eq!(redo_changes.rows, vec![row("r1"), row("r2")]);
}

#[test]
fn boot_skips_of_redo_marker_when_redo_record_is_missing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("wal");

    marker(&wal, 0x10, 30, &MarkerChanges::OfRedo);
    forward(&wal, 0x10);
    marker(&wal, 0x11, 31, &MarkerChanges::Rows(vec![row("kept")]));
    forward(&wal, 0x11);
    wal.sync().expect("sync");

    let entries = UnjournaledEntries::new();
    let kept = entries
        .recover(&wal.replay().expect("replay"), wal.floor_holds())
        .expect("missing redo must not abort boot recovery");
    assert_eq!(kept, 1);
    assert_eq!(entries.take_recovered(4, 30), None);
    assert_eq!(
        entries.take_recovered(4, 31).expect("valid entry").rows,
        vec![row("kept")]
    );
}
