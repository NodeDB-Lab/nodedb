use super::super::undo_drain::BatchDrained;
use super::*;
use crate::data::executor::handlers::transaction::undo::{
    TimeseriesIngestUndo, TimeseriesTruncateUndo,
};
use crate::engine::array::ArrayTileSnapshot;

/// Hand every entry of `log` to `undo`, newest first, with its forward
/// position in the log and the batch whose write it reverses. The
/// entries of one batch come together, the newest batch first. The
/// first error stops the drain.
pub(in crate::data::executor::handlers::transaction::redo_apply::batched) fn drain_newest_first(
    log: SpillableUndo,
    mut undo: impl FnMut(usize, BatchAt, UndoEntry) -> Result<(), UndoError>,
) -> Result<(), DrainStop> {
    let mut drain = log.into_drain();
    loop {
        match drain.drain_batch(&mut undo)? {
            BatchDrained::Boundary { .. } => {}
            BatchDrained::Empty => return Ok(()),
        }
    }
}

fn collection(name: &str) -> CollectionKey {
    (DatabaseId::DEFAULT, TenantId::new(1), name.to_string())
}

fn ingest(name: &str) -> UndoEntry {
    UndoEntry::TimeseriesIngest(TimeseriesIngestUndo {
        collection_key: collection(name),
        memtable_before: None,
        memtable_config_before: None,
        memtable_memory_bytes_before: None,
        last_value_cache_before: None,
        series_catalog_before: None,
        last_ts_ingest_before: None,
        reservation_bytes_before: None,
    })
}

fn truncate(name: &str) -> UndoEntry {
    UndoEntry::TimeseriesTruncate(Box::new(TimeseriesTruncateUndo {
        collection_key: collection(name),
        ended: Vec::new(),
        replay_stamp: None,
        stamp_file: None,
        cagg_image: None,
        newest_truncate: None,
        last_value_cache: None,
        series_catalog: None,
    }))
}

fn stats(label: &str) -> UndoEntry {
    UndoEntry::StatsRestore {
        key: label.to_string(),
        prior: None,
    }
}

fn label(entry: &UndoEntry) -> String {
    match entry {
        UndoEntry::StatsRestore { key, .. } => key.clone(),
        UndoEntry::TimeseriesIngest(undo) => undo.collection_key.2.clone(),
        _ => panic!("the tests record stats and ingest entries only"),
    }
}

fn at(arm: RedoArm, batch: u32) -> BatchAt {
    BatchAt { arm, batch }
}

fn tiles(prefixes: &[u64]) -> UndoEntry {
    UndoEntry::ArrayTiles {
        array_id: ArrayId::new(TenantId::new(1), "grid"),
        snapshot: ArrayTileSnapshot::of_tiles(
            prefixes
                .iter()
                .map(|prefix| (TileId::new(*prefix, 0), None))
                .collect(),
        ),
    }
}

/// Both lanes, spilled between batches, drain in the reverse of the
/// order they were recorded in, with each entry's forward position and
/// batch, the newest batch first.
#[test]
fn rollback_reads_spilled_entries_newest_first() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut space = SpillSpace::new(dir.path().join("undo"), "test", 0);
    let mut undo = SpillableUndo::default();
    let mut recorded = Vec::new();
    for batch in 0..6u32 {
        let arm = if batch < 3 {
            RedoArm::Document
        } else {
            RedoArm::Timeseries
        };
        undo.enter(at(arm, batch));
        for index in 0..300u32 {
            let name = format!("b{batch}-{index}");
            let entry = if index % 97 == 0 {
                ingest(&name)
            } else {
                stats(&name)
            };
            recorded.push((at(arm, batch), name));
            undo.record([entry]);
        }
        if batch % 2 == 0 {
            undo.spill(&mut space).expect("spill");
            assert_eq!(undo.hot_bytes(), 0, "the spill lane holds no RAM entry");
            assert_eq!(
                std::fs::read_dir(dir.path().join("undo")).map_or(0, |files| files.count()),
                1,
                "every spill appends to one file"
            );
        }
    }
    assert!(undo.ram_lane_len() > 0 && undo.spill_lane_len() > 0);

    let mut drained = Vec::new();
    drain_newest_first(undo, |index, batch, entry| {
        drained.push((index, batch, label(&entry)));
        Ok(())
    })
    .unwrap_or_else(|_| panic!("drain"));
    assert_eq!(
        std::fs::read_dir(dir.path().join("undo")).map_or(0, |files| files.count()),
        0,
        "every spill went to one file, which the drain removed"
    );

    let total = recorded.len();
    assert_eq!(drained.len(), total);
    for (position, (index, batch, name)) in drained.into_iter().enumerate() {
        let forward = total - 1 - position;
        assert_eq!(index, forward, "entry {name} keeps its forward position");
        assert_eq!((batch, name), recorded[forward].clone());
    }
}

/// The first error stops the drain, and no older entry applies.
#[test]
fn a_drain_stops_at_the_entry_that_does_not_reverse() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut space = SpillSpace::new(dir.path().join("undo"), "test", 0);
    let mut undo = SpillableUndo::default();
    undo.record([stats("a"), stats("b")]);
    undo.spill(&mut space).expect("spill");
    undo.record([stats("c"), ingest("d")]);
    let mut applied = Vec::new();
    let drained = drain_newest_first(undo, |index, _, entry| {
        let name = label(&entry);
        if name == "b" {
            return Err(UndoError::mismatch(index, "b does not reverse"));
        }
        applied.push(name);
        Ok(())
    });
    match drained {
        Err(DrainStop::Undo(error)) => assert_eq!(error.entry_index, 1),
        _ => panic!("the drain stops at b"),
    }
    assert_eq!(applied, ["d", "c"]);
}

/// A timeseries collection keeps the snapshot of its first ingest, and
/// a truncate of it ends the run: the next ingest keeps its own.
#[test]
fn a_truncate_ends_a_timeseries_snapshot_run() {
    let mut undo = SpillableUndo::default();
    undo.record([ingest("m"), ingest("m"), ingest("n"), ingest("m")]);
    assert_eq!(undo.ram_lane_len(), 2, "one snapshot per collection");
    undo.record([truncate("m"), ingest("m"), ingest("m"), ingest("n")]);
    assert_eq!(
        undo.ram_lane_len(),
        4,
        "the truncate and the first ingest after it"
    );
}

/// An array tile keeps the snapshot of its first write: a later
/// snapshot keeps only the tiles no earlier one holds.
#[test]
fn array_tiles_collapse_per_tile() {
    let mut undo = SpillableUndo::default();
    undo.record([tiles(&[1, 2])]);
    undo.record([tiles(&[2, 1])]);
    assert_eq!(undo.spill_lane_len(), 1, "every tile was touched before");
    undo.record([tiles(&[2, 3])]);
    assert_eq!(undo.spill_lane_len(), 2, "tile 3 is new");
}
