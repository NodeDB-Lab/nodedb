use super::*;

fn base_snapshot(id: u64, end_lsn: u64) -> SnapshotMeta {
    base_holding(id, end_lsn, end_lsn)
}

/// A base whose cores hold records up to `applied_high`, above their
/// floors up to `end_lsn`.
fn base_holding(id: u64, end_lsn: u64, applied_high: u64) -> SnapshotMeta {
    SnapshotMeta {
        format_version: SNAPSHOT_FORMAT_VERSION,
        snapshot_id: id,
        begin_lsn: Lsn::new(1),
        end_lsn: Lsn::new(end_lsn),
        applied_high_lsn: Lsn::new(applied_high),
        created_at_us: 1_700_000_000_000_000,
        created_by: "node-1".into(),
        kind: SnapshotKind::Base,
        parent_id: None,
        data_bytes: 1_000_000,
    }
}

/// A base that reuses the chunks of `parent`.
fn incremental(id: u64, applied_high: u64, parent: u64) -> SnapshotMeta {
    SnapshotMeta {
        kind: SnapshotKind::Delta,
        parent_id: Some(parent),
        ..base_holding(id, applied_high, applied_high)
    }
}

#[test]
fn empty_catalog() {
    let cat = SnapshotCatalog::new();
    assert!(cat.is_empty());
    assert!(cat.find_base(Lsn::new(100)).is_none());
}

#[test]
fn find_base_snapshot() {
    let mut cat = SnapshotCatalog::new();
    cat.add(base_snapshot(1, 100));
    cat.add(base_snapshot(2, 500));

    // Target LSN 300: should pick base #1 (end_lsn=100 <= 300).
    let base = cat.find_base(Lsn::new(300)).unwrap();
    assert_eq!(base.snapshot_id, 1);

    // Target LSN 600: should pick base #2 (end_lsn=500 <= 600).
    let base = cat.find_base(Lsn::new(600)).unwrap();
    assert_eq!(base.snapshot_id, 2);

    // Target LSN 50: no base covers it.
    assert!(cat.find_base(Lsn::new(50)).is_none());
}

#[test]
fn an_incremental_base_restores_on_its_own() {
    let mut cat = SnapshotCatalog::new();
    cat.add(base_snapshot(1, 100));
    cat.add(incremental(2, 200, 1));
    assert_eq!(cat.find_base(Lsn::new(250)).unwrap().snapshot_id, 2);
    assert_eq!(cat.find_base(Lsn::new(150)).unwrap().snapshot_id, 1);
}

/// A core applies records out of LSN order, so its files can hold a record
/// above its floor. A base holding a write after the target must never be
/// chosen, whatever its floors say.
#[test]
fn find_base_never_picks_a_base_above_the_target() {
    let mut cat = SnapshotCatalog::new();
    cat.add(base_holding(1, 100, 100));
    cat.add(base_holding(2, 200, 260));

    // Base #2's floor (200) is below 250, but it holds record 260.
    assert_eq!(cat.find_base(Lsn::new(250)).unwrap().snapshot_id, 1);
    assert_eq!(cat.find_base(Lsn::new(260)).unwrap().snapshot_id, 2);
    for target in [0, 50, 99, 100, 150, 259, 260, 1_000] {
        if let Some(base) = cat.find_base(Lsn::new(target)) {
            assert!(
                base.applied_high_lsn <= Lsn::new(target),
                "base #{} holds lsn {} past target {target}",
                base.snapshot_id,
                base.applied_high_lsn.as_u64()
            );
        }
    }
}

#[test]
fn snapshot_meta_roundtrip_format_version() {
    let meta = base_snapshot(42, 500);
    assert_eq!(meta.format_version, SNAPSHOT_FORMAT_VERSION);

    // Serialize and deserialize via MessagePack.
    let bytes = zerompk::to_msgpack_vec(&meta).expect("serialize");
    let decoded: SnapshotMeta = zerompk::from_msgpack(&bytes).expect("deserialize");

    assert_eq!(decoded, meta);
    decoded
        .validate_format_version()
        .expect("current version must validate");
}

#[test]
fn snapshot_meta_rejects_unknown_format_version() {
    let mut meta = base_snapshot(7, 200);
    meta.format_version = SNAPSHOT_FORMAT_VERSION + 1;

    let err = meta
        .validate_format_version()
        .expect_err("must reject future version");

    let msg = err.to_string();
    assert!(
        msg.contains("format_version"),
        "error message should mention format_version: {msg}"
    );
    assert!(
        msg.contains(&(SNAPSHOT_FORMAT_VERSION + 1).to_string()),
        "error message should contain the bad version: {msg}"
    );
}
