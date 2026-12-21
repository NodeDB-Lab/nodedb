use super::*;

fn boundary(reads: Vec<VersionedReadEntry>) -> CommitBoundary {
    CommitBoundary {
        origin: RedoOrigin::Commit,
        snapshot_ordinal: Some(9),
        reads,
        judged_at_ms: 1_700_000_000_000,
    }
}

#[test]
fn a_boundary_round_trips() {
    let boundary = boundary(Vec::new()).with_crc(7);
    let bytes = boundary.to_bytes().expect("encode");
    assert_eq!(RedoBoundary::from_bytes(&bytes).expect("decode"), boundary);
    assert!(RedoBoundary::from_bytes(b"\x01").is_err());
}

/// A read set past the record limit spreads over pieces that each fit,
/// all below the record they name, and the pieces join back.
#[test]
fn a_large_boundary_spreads_over_pieces_below_its_record() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = crate::wal::WalManager::open_for_testing(&dir.path().join("w.wal")).expect("wal");
    // Each entry encodes to more than 40 bytes.
    let entries = u32::try_from(wal.max_payload() / 40 + 1).expect("entry count");
    let reads = (0..entries)
        .map(|index| VersionedReadEntry {
            engine: nodedb_types::calvin::EngineTag::Document,
            collection: format!("collection-with-a-long-name-{index}"),
            key: nodedb_types::calvin::ReadKeyIdent::Predicate,
            home_vshard: Some(index),
        })
        .collect();
    let boundary = boundary(reads);
    let stored = boundary.clone().with_crc(0);
    assert!(stored.to_bytes().expect("encode").len() > wal.max_payload());
    let bodies = stored.piece_bodies(wal.max_payload()).expect("bodies");
    assert!(bodies.len() > 1);
    for piece in RedoBoundaryPiece::of(u64::MAX, bodies.clone()).expect("pieces") {
        assert!(piece.to_bytes().expect("encode piece").len() <= wal.max_payload());
    }
    let record = crate::wal::RedoRecord {
        version: 1,
        ops: Vec::new(),
        calvin_stamp: None,
        cross_shard_applied: None,
        row_sources: Vec::new(),
        publishes: Vec::new(),
        row_changes: Vec::new(),
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    };
    let lsn = wal
        .appender(crate::wal::manager::NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User)
        .append_bounded_transaction_redo_bytes(
            crate::types::TenantId::new(1),
            crate::types::VShardId::new(0),
            crate::types::DatabaseId::DEFAULT,
            &record.to_bytes().expect("encode record"),
            boundary.clone(),
        )
        .expect("append")
        .as_u64();
    wal.sync().expect("sync");
    let records = wal.replay().expect("replay");
    let found = boundaries_in(&records).expect("boundaries");
    let redo = records
        .iter()
        .find(|record| record.header.lsn == lsn)
        .expect("redo record");
    let stored = boundary_of(&found, redo).expect("its boundary");
    assert_eq!(stored.boundary.reads, boundary.reads);
    assert_eq!(stored.lsns.len(), bodies.len());
    assert!(stored.lsns.iter().all(|piece| *piece < lsn));
}
